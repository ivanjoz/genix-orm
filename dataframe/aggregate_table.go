package dataframe

import (
	"cmp"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"strconv"
)

// ─────────────────────────────────────────────────────────────────────────────
// SQL aggregate tables: how genix-orm's SQL drivers (pgdriver, mariadbdriver) keep a frame. Instead
// of files in a store, compacted from a change log, one table per frame holds every row of every
// file, already summed:
//
//	(partition, packed key) → one column per summed column (INT for an int32 field, else BIGINT), updated
//
// The write path keeps it exact in the record's own transaction: it subtracts the lines the stored
// record gave and adds the lines the written one gives (AddLines), one upsert per touched row. So a
// read is a range scan, with nothing to compact, no lock and no store.
//
// The packed key is the line's Keys then Rows, each in its Column.Bits, the first Key in the high
// bits: rows sort by Keys then Rows, a range of the first Key is a range of packed keys, and a file
// is a contiguous run. The frame's columns must fit 63 bits (CheckPackedKey).
//
// A row whose sums net to zero stays, with the moment it emptied: ReadChanged must still tell a
// client holding the file that the row is gone.
//
// A frame with a Part keeps that column in partition_id instead of the packed key:
//
//	partition_id = the table's partition << Part.Bits | the Part value
//
// so the table's partition keeps the high bits and all of its Part values are one contiguous range.
// partition_id is an INT (31 bits) or, with UseInt64Part, a BIGINT (63 bits). Every read filters on the
// Part, a range of partition_id.
//
// UseWeekSpread takes the Part as a UnixDay and stores its epoch week (WeekOfDay) instead: one row per
// week, every summed column spread over 7 columns, Monday first (StoredSumsCount). A read turns each
// week row back into one row per day (partRowsOf), so nothing outside this file sees the week.
//
// File marks (mariadbdriver): instead of an `updated` per aggregate row, a side table keeps one row per
// file of the frame, the moment it last changed:
//
//	(table partition, Part value, file key = the packed Keys) → updated
//
// A write marks the files it moves (TouchedFiles); ReadChanged reads the marks of the selection first
// (one row per file, not per row), decides there which files the client must receive
// (PlanChangedFiles), and reads only their aggregate rows (AggregateRangesOf, ChangedFilesOfPlan). A
// row whose sums net to zero is deleted: its file's mark tells the client the file changed.
// ─────────────────────────────────────────────────────────────────────────────

// MaxPackedKeyBits is the width of a packed key: a BIGINT's non-negative range.
const MaxPackedKeyBits = 63

// WeekSpreadDays is how many columns a week-spread frame keeps per summed column: one per day.
const WeekSpreadDays = 7

// AggregateRow is one row of an aggregate table: its partition_id and packed key, its stored sums
// (Frame.StoredSumsCount of them) and the SUnixTime of its last change. partRowsOf sets Part and leaves
// Frame.SumsCount sums: the Sums, then the record count.
type AggregateRow struct {
	Partition int64
	PackedKey int64
	Sums      []int64
	// Updated is the SUnixTime of the row's last change: pgdriver's. mariadbdriver keeps file marks
	// instead and leaves it 0.
	Updated int64
	Part    int64
}

// WeekOfDay is the epoch week of a UnixDay and the day's slot in it, 0 = Monday … 6 = Sunday. Day 0,
// 1970-01-01, was a Thursday: day + 3 counts from the Monday before it.
func WeekOfDay(day int64) (week, slot int64) { return (day + 3) / 7, (day + 3) % 7 }

// firstDayOfWeek is the UnixDay of an epoch week's Monday.
func firstDayOfWeek(week int64) int64 { return week*7 - 3 }

// partitionIDBits is the width of partition_id: an INT's or a BIGINT's non-negative range.
func partitionIDBits(useInt64Part bool) int {
	if useInt64Part {
		return 63
	}
	return 31
}

// StoredSumsCount is how many summed columns the aggregate table keeps: SumsCount, 7 times over with a
// week spread.
func (frame *Frame) StoredSumsCount() int {
	if frame.UsesWeekSpread {
		return frame.SumsCount * WeekSpreadDays
	}
	return frame.SumsCount
}

// storedSumPosition is the aggregate column of a summed column on a day slot: with a week spread the
// columns go sum by sum, each with its 7 days (units_1 … units_7, sub_1 … sub_7).
func (frame *Frame) storedSumPosition(sumPosition int, slot int64) int {
	if frame.UsesWeekSpread {
		return sumPosition*WeekSpreadDays + int(slot)
	}
	return sumPosition
}

// StoredSumIsInt32 says whether the aggregate column at storedPosition sums an integer field that fits
// an int32: a SQL driver keeps it as an INT. Floats (× FloatScale), wider integers and the record
// count are BIGINT. A sum past the INT range fails its write.
func (frame *Frame) StoredSumIsInt32(storedPosition int) bool {
	sumPosition := storedPosition
	if frame.UsesWeekSpread {
		sumPosition = storedPosition / WeekSpreadDays
	}
	if sumPosition >= len(frame.Sums) {
		return false
	}
	column := frame.Sums[sumPosition]
	return !column.IsFloat && column.Bits >= 1 && column.Bits <= 31
}

// PartitionOf is the partition_id a line of a table partition goes to, and with a week spread its day
// slot. A Part value or a table partition past its bits fails: the write refuses it before anything
// commits.
func (frame *Frame) PartitionOf(basePartition int64, line Line) (partition, slot int64, err error) {
	if frame.Part == nil {
		return basePartition, 0, nil
	}
	partValue, partBits := line[len(line)-1], frame.Part.Bits
	if partValue < 0 {
		return 0, 0, fmt.Errorf("dataframe: frame %q Part %s holds %d: it takes no negative value", frame.Name, frame.Part.FieldName, partValue)
	}
	if frame.UsesWeekSpread {
		partValue, slot = WeekOfDay(partValue)
	}
	if partValue >= int64(1)<<partBits {
		return 0, 0, fmt.Errorf("dataframe: frame %q Part %s holds %d, past its %d-bit width", frame.Name, frame.Part.FieldName, partValue, partBits)
	}
	if baseBits := partitionIDBits(frame.UsesInt64Part) - partBits; basePartition < 0 || basePartition >= int64(1)<<baseBits {
		return 0, 0, fmt.Errorf("dataframe: frame %q partition %d is past the %d bits its Part leaves in partition_id", frame.Name, basePartition, baseBits)
	}
	return basePartition<<partBits | partValue, slot, nil
}

// PartitionRange is the inclusive partition_id range a read of a table partition scans: that partition
// alone without a Part, the selection's Part range with one (the weeks holding it, with a week spread).
func (frame *Frame) PartitionRange(basePartition int64, selection Selection) (from, to int64) {
	if frame.Part == nil {
		return basePartition, basePartition
	}
	fromPart, toPart := selection.FromPart, selection.ToPart
	if frame.UsesWeekSpread {
		fromPart, _ = WeekOfDay(fromPart)
		toPart, _ = WeekOfDay(toPart)
	}
	maxPart := int64(1)<<frame.Part.Bits - 1
	base := basePartition << frame.Part.Bits
	return base | min(max(fromPart, 0), maxPart), base | min(max(toPart, 0), maxPart)
}

// PartitionsOf is the inclusive partition_id range every row of a table partition lies in: what a
// rebuild of that partition deletes.
func (frame *Frame) PartitionsOf(basePartition int64) (from, to int64) {
	if frame.Part == nil {
		return basePartition, basePartition
	}
	base := basePartition << frame.Part.Bits
	return base, base | (int64(1)<<frame.Part.Bits - 1)
}

// keyColumns are the frame's packed-key columns: its Keys, then its Rows.
func (frame *Frame) keyColumns() []Column { return slices.Concat(frame.Keys, frame.Rows) }

// CheckPackedKey refuses a frame whose Keys and Rows don't fit a packed key: a SQL driver calls it
// when the schema compiles.
func (frame *Frame) CheckPackedKey(tableName string) error {
	totalBits := 0
	for _, column := range frame.keyColumns() {
		if column.Bits < 1 {
			return fmt.Errorf(`dataframe: %s frame %q column %s has no packed-key width: declare it (frame:"row,20")`, tableName, frame.Name, column.FieldName)
		}
		totalBits += column.Bits
	}
	if totalBits > MaxPackedKeyBits {
		return fmt.Errorf(`dataframe: %s frame %q Keys and Rows take %d bits, a packed key holds %d: declare narrower widths (frame:"row,20")`,
			tableName, frame.Name, totalBits, MaxPackedKeyBits)
	}
	return nil
}

// PackKey is the packed key of a line's Keys and Rows. A value past its column's width fails: the
// write refuses it before anything commits.
func (frame *Frame) PackKey(line Line) (int64, error) {
	packed := int64(0)
	for position, column := range frame.keyColumns() {
		value := line[position]
		if value < 0 || value >= int64(1)<<column.Bits {
			return 0, fmt.Errorf("dataframe: frame %q column %s holds %d, past its %d-bit packed-key width", frame.Name, column.FieldName, value, column.Bits)
		}
		packed = packed<<column.Bits | value
	}
	return packed, nil
}

// unpackKey splits a packed key into its Keys and its Rows values.
func (frame *Frame) unpackKey(packed int64) (keys, rowValues []int64) {
	columns := frame.keyColumns()
	values := make([]int64, len(columns))
	for position := len(columns) - 1; position >= 0; position-- {
		values[position] = packed & (int64(1)<<columns[position].Bits - 1)
		packed >>= columns[position].Bits
	}
	return values[:len(frame.Keys)], values[len(frame.Keys):]
}

// PackedKeyRange is the inclusive range of packed keys a selection's files lie in: Keys[0] from
// FromKey to ToKey, with the pinned Keys after it. With pinned Keys and more than one Keys[0] value
// the range also spans unpinned files, which RowsOfAggregate drops. A frame without Keys reads every
// packed key: its Part range is the selection.
func (frame *Frame) PackedKeyRange(selection Selection) (from, to int64) {
	columns := frame.keyColumns()
	if len(frame.Keys) == 0 {
		totalBits := 0
		for _, column := range columns {
			totalBits += column.Bits
		}
		return 0, int64(1)<<totalBits - 1
	}
	bound := func(firstKey int64, fillWithMax bool) int64 {
		packed := int64(0)
		for position, column := range columns {
			value := int64(0)
			switch {
			case position == 0:
				value = firstKey
			case position <= len(selection.PinnedKeys):
				value = selection.PinnedKeys[position-1]
			case fillWithMax:
				value = int64(1)<<column.Bits - 1
			}
			value = min(max(value, 0), int64(1)<<column.Bits-1)
			packed = packed<<column.Bits | value
		}
		return packed
	}
	return bound(selection.FromKey, false), bound(selection.ToKey, true)
}

// AddLines adds the lines of a record of a table partition to the deltas, by partition_id then packed
// key, each multiplied by sign: +1 for the lines a written record gives, -1 for the lines its stored
// version gave. The record count, when the frame keeps one, moves by sign per line. With a week spread
// a line moves the columns of its day.
func (frame *Frame) AddLines(deltas map[int64]map[int64][]int64, basePartition int64, lines []Line, sign int64) error {
	for _, line := range lines {
		partition, slot, err := frame.PartitionOf(basePartition, line)
		if err != nil {
			return err
		}
		packed, err := frame.PackKey(line)
		if err != nil {
			return err
		}
		partitionDeltas := deltas[partition]
		if partitionDeltas == nil {
			partitionDeltas = map[int64][]int64{}
			deltas[partition] = partitionDeltas
		}
		sums := partitionDeltas[packed]
		if sums == nil {
			sums = make([]int64, frame.StoredSumsCount())
			partitionDeltas[packed] = sums
		}
		for position, value := range frame.sumsOf(line) {
			sums[frame.storedSumPosition(position, slot)] += sign * value
		}
		if frame.CountsRecords {
			sums[frame.storedSumPosition(frame.SumsCount-1, slot)] += sign
		}
	}
	return nil
}

// MovesDay says whether a week-spread delta (StoredSumsCount sums) moves any sum of the day at slot:
// only those days take the write's moment.
func (frame *Frame) MovesDay(storedSums []int64, slot int) bool {
	for position := range frame.SumsCount {
		if storedSums[frame.storedSumPosition(position, int64(slot))] != 0 {
			return true
		}
	}
	return false
}

// SortedDeltas are the deltas that move a sum, by ascending packed key: the order every write
// upserts them in, so two writes of one partition lock their shared rows in the same order and
// never deadlock on them.
func SortedDeltas(deltas map[int64][]int64) []AggregateRow {
	rows := make([]AggregateRow, 0, len(deltas))
	for packed, sums := range deltas {
		if slices.ContainsFunc(sums, func(sum int64) bool { return sum != 0 }) {
			rows = append(rows, AggregateRow{PackedKey: packed, Sums: sums})
		}
	}
	slices.SortFunc(rows, func(left, right AggregateRow) int { return cmp.Compare(left.PackedKey, right.PackedKey) })
	return rows
}

// partRowsOf turns the stored rows a read scanned (ascending partition_id, then packed key) into rows of
// one Part value each, within the selection's Part range, ordered by Part then packed key. Without a
// week spread the Part is the low bits of partition_id. With one, a week row gives a row per day of the
// range, holding that day's sums; a day it holds nothing for still comes out, all zeros, so
// ChangedFilesOfAggregate sees the row's Updated. A frame without a Part gets its rows back as they are.
func (frame *Frame) partRowsOf(storedRows []AggregateRow, selection Selection) []AggregateRow {
	if frame.Part == nil {
		return storedRows
	}
	partMask := int64(1)<<frame.Part.Bits - 1
	partRows := make([]AggregateRow, 0, len(storedRows))
	if !frame.UsesWeekSpread {
		for _, stored := range storedRows {
			if stored.Part = stored.Partition & partMask; stored.Part >= selection.FromPart && stored.Part <= selection.ToPart {
				partRows = append(partRows, stored)
			}
		}
		return partRows
	}
	dayRows := partRows
	for _, stored := range storedRows {
		monday := firstDayOfWeek(stored.Partition & partMask)
		for slot := range int64(WeekSpreadDays) {
			day := monday + slot
			if day < selection.FromPart || day > selection.ToPart {
				continue
			}
			daySums := make([]int64, frame.SumsCount)
			for position := range daySums {
				daySums[position] = stored.Sums[frame.storedSumPosition(position, slot)]
			}
			dayRows = append(dayRows, AggregateRow{Partition: stored.Partition, PackedKey: stored.PackedKey, Sums: daySums, Updated: stored.Updated, Part: day})
		}
	}
	slices.SortStableFunc(dayRows, func(left, right AggregateRow) int {
		return cmp.Or(cmp.Compare(left.Part, right.Part), cmp.Compare(left.PackedKey, right.PackedKey))
	})
	return dayRows
}

// RowsOfAggregate turns the aggregate rows of a selection's range (ascending partition_id, then packed
// key) into the frame's rows: the selected files only, rows that net to zero dropped. A frame with a
// Part gives its rows by Part, then Keys and Rows.
func (frame *Frame) RowsOfAggregate(aggregateRows []AggregateRow, selection Selection) []Row {
	aggregateRows = frame.partRowsOf(aggregateRows, selection)
	rows := make([]Row, 0, len(aggregateRows))
	for _, aggregateRow := range aggregateRows {
		if !slices.ContainsFunc(aggregateRow.Sums, func(sum int64) bool { return sum != 0 }) {
			continue
		}
		keys, rowValues := frame.unpackKey(aggregateRow.PackedKey)
		if selection.matches(keys) {
			rows = append(rows, Row{Keys: keys, RowValues: rowValues, Sums: aggregateRow.Sums, Part: aggregateRow.Part})
		}
	}
	return rows
}

// AggregateShape names an aggregate table's layout: the frame's Shape (its Part included), its
// packed-key widths and its sums' widths, which pick INT or BIGINT columns. A driver rebuilds the
// table when it changes.
func (frame *Frame) AggregateShape() string { return frame.aggregateShapeOf(frame.Shape) }

// aggregateShapeOf is AggregateShape over a given frame Shape: a shared frame's layout shape is its
// Shape at the layout Version.
func (frame *Frame) aggregateShapeOf(shape string) string {
	layout := shape
	for _, column := range frame.keyColumns() {
		layout += "|" + strconv.Itoa(column.Bits)
	}
	for _, column := range frame.Sums {
		layout += "|s" + strconv.Itoa(column.Bits)
	}
	return fmt.Sprintf("%08x", crc32.ChecksumIEEE([]byte("aggregate-v2|"+layout)))
}

// ChangedFilesOfAggregate answers a client holding raw files (ReadChanged's wire) from the aggregate
// rows of a selection's range, ascending. A held copy at snapshot S is resent when a row of its file
// changed after S; every file goes out when the client holds another generation (the aggregate's
// shape). The files carry the snapshot now − TargetLag, not now: a write stamped just before now may
// commit after this read, and a snapshot below its stamp makes the next read resend its file.
//
// A frame with a Part answers the selection's whole Part range: a file is one Part value and Keys
// value, and its keys are the Part then the Keys (FileKeysOf). A frame whose Part is a day and has no
// Keys so serves the client one file per day, as a frame keyed by the day does. With a week spread a
// file changes with any day of its week: the aggregate row's Updated is the week's.
func (frame *Frame) ChangedFilesOfAggregate(aggregateRows []AggregateRow, selection Selection, heldGeneration string, held []HeldFile, now int64) ChangedFiles {
	aggregateRows = frame.partRowsOf(aggregateRows, selection)
	snapshot := now - TargetLag
	generation := frame.AggregateShape()
	answer := ChangedFiles{Generation: generation, RowColumnCount: uint8(len(frame.Rows)), SumsCount: uint8(frame.SumsCount), Snapshot: snapshot}
	heldSnapshots := map[string]int64{}
	if heldGeneration == generation {
		for _, heldFile := range held {
			heldSnapshots[keysToken(heldFile.Keys)] = heldFile.Snapshot
		}
	}
	isAnswered := map[string]bool{}

	// The rows of one file are a contiguous run of the rows, ascending by Part then packed key.
	for runStart := 0; runStart < len(aggregateRows); {
		keys, _ := frame.unpackKey(aggregateRows[runStart].PackedKey)
		runPart := aggregateRows[runStart].Part
		runEnd, lastUpdated := runStart, int64(0)
		file := File{Snapshot: snapshot, Rows: make([][]int64, len(frame.Rows)), Sums: make([][]int64, frame.SumsCount), UsesZeroSumsMask: frame.UsesZeroSumsMask}
		for ; runEnd < len(aggregateRows); runEnd++ {
			rowKeys, rowValues := frame.unpackKey(aggregateRows[runEnd].PackedKey)
			if aggregateRows[runEnd].Part != runPart || !slices.Equal(rowKeys, keys) {
				break
			}
			lastUpdated = max(lastUpdated, aggregateRows[runEnd].Updated)
			if !slices.ContainsFunc(aggregateRows[runEnd].Sums, func(sum int64) bool { return sum != 0 }) {
				continue
			}
			for position, value := range rowValues {
				file.Rows[position] = append(file.Rows[position], value)
			}
			for position, sum := range aggregateRows[runEnd].Sums {
				file.Sums[position] = append(file.Sums[position], sum)
			}
		}
		runStart = runEnd
		if !selection.matches(keys) {
			continue
		}
		fileKeys := frame.FileKeysOf(runPart, keys)
		token := keysToken(fileKeys)
		isAnswered[token] = true
		heldSnapshot, isHeld := heldSnapshots[token]
		hasRows := len(file.Rows[0]) > 0
		if (isHeld && heldSnapshot >= lastUpdated) || (!isHeld && !hasRows) {
			continue
		}
		changed := ChangedFile{Keys: fileKeys, Snapshot: snapshot}
		if hasRows {
			changed.Content = EncodeFile(file)
		}
		answer.Files = append(answer.Files, changed)
	}
	// A held file the table has no row of: answered empty.
	for _, heldFile := range held {
		if token := keysToken(heldFile.Keys); !isAnswered[token] && frame.isSelectedFile(heldFile.Keys, selection) {
			isAnswered[token] = true
			answer.Files = append(answer.Files, ChangedFile{Keys: heldFile.Keys, Snapshot: snapshot})
		}
	}
	return answer
}

// FileKeysOf are the keys a client names a file by: its Keys, after its Part value on a frame with one.
func (frame *Frame) FileKeysOf(part int64, keys []int64) []int64 {
	if frame.Part == nil {
		return keys
	}
	return append([]int64{part}, keys...)
}

// isSelectedFile says whether a client's file keys (FileKeysOf) name a file of the selection.
func (frame *Frame) isSelectedFile(fileKeys []int64, selection Selection) bool {
	if frame.Part == nil {
		return len(fileKeys) == len(frame.Keys) && selection.matches(fileKeys)
	}
	return len(fileKeys) == 1+len(frame.Keys) && fileKeys[0] >= selection.FromPart && fileKeys[0] <= selection.ToPart &&
		selection.matches(fileKeys[1:])
}

// SelectionOfLeadingPart turns a selection that names the Part as the leading key (FrameSQL's, whose
// frame declares the Part as its first key) into the frame's: the Part range from FromKey and ToKey,
// then the pinned values as the frame's Keys, the first one as its Keys[0] range.
func (frame *Frame) SelectionOfLeadingPart(leading Selection) Selection {
	selection := Selection{FromPart: leading.FromKey, ToPart: leading.ToKey, ToKey: math.MaxInt64}
	if len(leading.PinnedKeys) > 0 {
		selection.FromKey, selection.ToKey = leading.PinnedKeys[0], leading.PinnedKeys[0]
		selection.PinnedKeys = leading.PinnedKeys[1:]
	}
	return selection
}

// WithLeadingPart puts each row's Part before its Keys, as a reader that declares the Part as the
// frame's first key (FrameSQL) expects them.
func WithLeadingPart(rows []Row) []Row {
	for position := range rows {
		rows[position].Keys = append([]int64{rows[position].Part}, rows[position].Keys...)
	}
	return rows
}

func keysToken(keys []int64) string { return fmt.Sprint(keys) }
