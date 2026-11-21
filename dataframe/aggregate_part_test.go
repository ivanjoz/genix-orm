package dataframe

import (
	"cmp"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unsafe"
)

type partTestRecord struct {
	Date      int16
	SiteID    int16
	ProductID int32
	Units     int32
	Status    int8
}

// partTestFrame keeps the week of Date in partition_id (13 bits); partDayTestFrame keeps the day (15).
type partTestFrame struct {
	Date      int16 `frame:"part,13"`
	SiteID    int16 `frame:"key"`
	ProductID int32 `frame:"row,20"`
	Units     int32 `frame:"sum"`
}

type partDayTestFrame struct {
	Date      int16 `frame:"part"`
	SiteID    int16 `frame:"key"`
	ProductID int32 `frame:"row,20"`
	Units     int32 `frame:"sum"`
}

func (record *partTestRecord) toFrames(lines []partTestFrame) []partTestFrame {
	if record.Status == 0 {
		return lines
	}
	return append(lines, partTestFrame{Date: record.Date, SiteID: record.SiteID, ProductID: record.ProductID, Units: record.Units})
}

func (record *partTestRecord) toDayFrames(lines []partDayTestFrame) []partDayTestFrame {
	if record.Status == 0 {
		return lines
	}
	return append(lines, partDayTestFrame{Date: record.Date, SiteID: record.SiteID, ProductID: record.ProductID, Units: record.Units})
}

func compilePartTestFrame(t *testing.T, useWeekSpread bool) *Frame {
	t.Helper()
	projection := ProjectionOf((*partTestRecord).toDayFrames)
	if useWeekSpread {
		projection = ProjectionOf((*partTestRecord).toFrames)
	}
	table, err := Compile("part_test", 9, []Spec{{Name: "stock", Count: true, UseWeekSpread: useWeekSpread, Projection: projection}})
	if err != nil {
		t.Fatal(err)
	}
	frame := &table.Frames[0]
	if err := frame.CheckPackedKey("part_test"); err != nil {
		t.Fatal(err)
	}
	return frame
}

// TestWeekOfDay pins the epoch week: weeks start on Monday, and 2026-11-16 (UnixDay 20773) is one.
func TestWeekOfDay(t *testing.T) {
	for _, test := range []struct{ day, week, slot int64 }{
		{0, 0, 3},        // 1970-01-01, a Thursday
		{4, 1, 0},        // 1970-01-05, the first Monday
		{20773, 2968, 0}, // 2026-11-16, Monday
		{20775, 2968, 2}, // 2026-11-18, Wednesday
		{20779, 2968, 6}, // 2026-11-22, Sunday
		{20780, 2969, 0}, // 2026-11-23, Monday
	} {
		week, slot := WeekOfDay(test.day)
		if week != test.week || slot != test.slot || firstDayOfWeek(week)+slot != test.day {
			t.Fatalf("day %d: week %d slot %d, expected %d %d", test.day, week, slot, test.week, test.slot)
		}
	}
}

// TestPartAggregateMatchesBruteForce applies random inserts, updates and soft deletes as the SQL write
// path does, over several table partitions, with and without a week spread, and checks reads of a range
// of days against a brute-force sum of the records as they end.
func TestPartAggregateMatchesBruteForce(t *testing.T) {
	for _, useWeekSpread := range []bool{false, true} {
		frame := compilePartTestFrame(t, useWeekSpread)
		random := rand.New(rand.NewPCG(3, 4))
		type storedRecord struct {
			partition int64
			record    *partTestRecord
		}
		records := map[int]storedRecord{}
		// table[partition_id][packed key] is the aggregate table, as the upserts leave it.
		table := map[int64]map[int64]AggregateRow{}
		for step := range 4000 {
			recordID := random.IntN(300)
			stored, isStored := records[recordID]
			basePartition := int64(1 + random.IntN(3))
			if isStored {
				basePartition = stored.partition // a record never changes partition
			}
			written := &partTestRecord{Date: int16(20770 + random.IntN(16)), SiteID: int16(random.IntN(3)), ProductID: random.Int32N(5),
				Units: random.Int32N(100) - 40, Status: int8(random.IntN(4) % 3)}
			deltas := map[int64]map[int64][]int64{}
			if isStored {
				storedLines, _ := frame.linesOf(unsafe.Pointer(stored.record))
				if err := frame.AddLines(deltas, basePartition, storedLines, -1); err != nil {
					t.Fatal(err)
				}
			}
			writtenLines, _ := frame.linesOf(unsafe.Pointer(written))
			if err := frame.AddLines(deltas, basePartition, writtenLines, 1); err != nil {
				t.Fatal(err)
			}
			for partition, partitionDeltas := range deltas {
				for _, delta := range SortedDeltas(partitionDeltas) {
					if table[partition] == nil {
						table[partition] = map[int64]AggregateRow{}
					}
					row := table[partition][delta.PackedKey]
					if row.Sums == nil {
						row = AggregateRow{Partition: partition, PackedKey: delta.PackedKey, Sums: make([]int64, frame.StoredSumsCount())}
					}
					for position, sum := range delta.Sums {
						row.Sums[position] += sum
					}
					row.Updated = int64(step)
					table[partition][delta.PackedKey] = row
				}
			}
			records[recordID] = storedRecord{partition: basePartition, record: written}
		}

		// Read partition 2, days 20772..20781 (two partial weeks), site 1.
		selection := Selection{FromKey: 1, ToKey: 1, FromPart: 20772, ToPart: 20781}
		fromPartition, toPartition := frame.PartitionRange(2, selection)
		fromKey, toKey := frame.PackedKeyRange(selection)
		var scanned []AggregateRow
		for partition, rows := range table {
			for packed, row := range rows {
				if partition >= fromPartition && partition <= toPartition && packed >= fromKey && packed <= toKey {
					scanned = append(scanned, row)
				}
			}
		}
		slices.SortFunc(scanned, func(left, right AggregateRow) int {
			return cmp.Or(cmp.Compare(left.Partition, right.Partition), cmp.Compare(left.PackedKey, right.PackedKey))
		})
		got := frame.RowsOfAggregate(scanned, selection)

		type rowKey struct {
			date      int16
			productID int32
		}
		expectedSums := map[rowKey][2]int64{}
		for _, stored := range records {
			record := stored.record
			if stored.partition == 2 && record.Status != 0 && record.SiteID == 1 && record.Date >= 20772 && record.Date <= 20781 {
				key := rowKey{record.Date, record.ProductID}
				sums := expectedSums[key]
				expectedSums[key] = [2]int64{sums[0] + int64(record.Units), sums[1] + 1}
			}
		}
		var expected []Row
		for key, sums := range expectedSums {
			if sums[0] != 0 || sums[1] != 0 {
				expected = append(expected, Row{Part: int64(key.date), Keys: []int64{1}, RowValues: []int64{int64(key.productID)}, Sums: sums[:]})
			}
		}
		slices.SortFunc(expected, func(left, right Row) int {
			return cmp.Or(cmp.Compare(left.Part, right.Part), cmp.Compare(left.RowValues[0], right.RowValues[0]))
		})
		if len(got) != len(expected) || len(got) == 0 {
			t.Fatalf("week spread %t: got %d rows, expected %d", useWeekSpread, len(got), len(expected))
		}
		for position := range got {
			if !reflect.DeepEqual(got[position], expected[position]) {
				t.Fatalf("week spread %t row %d: got %+v, expected %+v", useWeekSpread, position, got[position], expected[position])
			}
		}

		// ReadChanged answers the whole range: a file per day and site, named [day, site], holding the
		// rows of that day only.
		answer := frame.ChangedFilesOfAggregate(scanned, selection, "", nil, 1_000_000)
		rowsByFile := map[[2]int64]int{}
		for _, changed := range answer.Files {
			file, err := DecodeFile(changed.Content, len(frame.Rows), frame.SumsCount)
			if err != nil {
				t.Fatal(err)
			}
			if len(changed.Keys) != 2 || changed.Keys[1] != 1 {
				t.Fatalf("week spread %t: file keys %v, expected [day 1]", useWeekSpread, changed.Keys)
			}
			rowsByFile[[2]int64{changed.Keys[0], changed.Keys[1]}] += len(file.Rows[0])
		}
		expectedRowsByFile := map[[2]int64]int{}
		for _, row := range expected {
			expectedRowsByFile[[2]int64{row.Part, 1}]++
		}
		if !reflect.DeepEqual(rowsByFile, expectedRowsByFile) {
			t.Fatalf("week spread %t: rows by file %v, expected %v", useWeekSpread, rowsByFile, expectedRowsByFile)
		}
	}
}

// dayOnlyTestFrame is a frame named by its day alone: the Part, with no Keys.
type dayOnlyTestFrame struct {
	Date      int16 `frame:"part,13"`
	ProductID int32 `frame:"row,20"`
	Units     int32 `frame:"sum"`
}

func (record *partTestRecord) toDayOnlyFrames(lines []dayOnlyTestFrame) []dayOnlyTestFrame {
	return append(lines, dayOnlyTestFrame{Date: record.Date, ProductID: record.ProductID, Units: record.Units})
}

// TestPartWithoutKeys: a week-spread frame with no Keys, read through its file marks: a write marks the
// days it moves, ReadChanged reads only the weeks of the days to send, answers a file per day named
// [day], resends only a held day whose mark is after its copy, empties a held day without a mark, and
// FrameSQL reads the day as the leading key.
func TestPartWithoutKeys(t *testing.T) {
	frame, marks, table7 := dayOnlyMarksFixture(t, false)
	selection := Selection{FromPart: 20770, ToPart: 20785}
	if fromPart, toPart, fromFileKey, toFileKey := frame.FileMarkRange(selection); fromPart != 20770 || toPart != 20785 || fromFileKey != 0 || toFileKey != 0 {
		t.Fatalf("mark range %d..%d, file keys %d..%d", fromPart, toPart, fromFileKey, toFileKey)
	}
	// readChanged is the driver's ReadChanged without a file cache: plan from the marks, scan the plan's
	// ranges, answer.
	scannedRows := 0
	readChanged := func(heldGeneration string, held []HeldFile) ChangedFiles {
		plan := frame.PlanChangedFiles(marks, selection, heldGeneration, held)
		scanned := scanRanges(table7, frame.AggregateRangesOf(7, plan.Send))
		scannedRows = len(scanned)
		answer, _, err := frame.ChangedFilesOfPlan(plan, scanned, nil, selection, 1_000)
		if err != nil {
			t.Fatal(err)
		}
		return answer
	}

	first := readChanged("", nil)
	if got := rowsByDayOf(t, frame, first); !reflect.DeepEqual(got, map[int64]int{20773: 1, 20775: 2, 20781: 1}) {
		t.Fatalf("first read: rows by day %v", got)
	}
	// The client holds the three days at snapshot 300, and 20770, which has no mark: Wednesday 20775
	// (marked at 500) is resent but not Monday 20773 of the same week, next Tuesday 20781 too, and 20770
	// is answered empty.
	held := []HeldFile{{Keys: []int64{20773}, Snapshot: 300}, {Keys: []int64{20775}, Snapshot: 300},
		{Keys: []int64{20781}, Snapshot: 300}, {Keys: []int64{20770}, Snapshot: 300}}
	second := readChanged(first.Generation, held)
	if got := rowsByDayOf(t, frame, second); !reflect.DeepEqual(got, map[int64]int{20770: 0, 20775: 2, 20781: 1}) {
		t.Fatalf("second read: rows by day %v", got)
	}
	// With every copy current nothing is read: no range, no row.
	current := []HeldFile{{Keys: []int64{20773}, Snapshot: 600}, {Keys: []int64{20775}, Snapshot: 600}, {Keys: []int64{20781}, Snapshot: 600}}
	if third := readChanged(first.Generation, current); len(third.Files) != 0 || scannedRows != 0 {
		t.Fatalf("a current client got %d files after scanning %d rows", len(third.Files), scannedRows)
	}

	// FrameSQL names the day as the leading key: its range is the Part range, its rows lead with the day.
	sqlSelection := frame.SelectionOfLeadingPart(Selection{FromKey: 20775, ToKey: 20775})
	rows := WithLeadingPart(frame.RowsOfAggregate(table7, sqlSelection))
	if len(rows) != 2 || !slices.Equal(rows[0].Keys, []int64{20775}) || rows[1].RowValues[0] != 9 || rows[1].Sums[0] != 4 {
		t.Fatalf("FrameSQL rows %+v", rows)
	}
}

// TestFileCache: with UseFileCache a file built from its rows is kept once its mark is older than
// TargetLag, served to the next client (a new device) without reading its rows, as the same bytes, and
// dropped once its mark moves; a file changed within TargetLag is not kept.
func TestFileCache(t *testing.T) {
	frame, marks, table7 := dayOnlyMarksFixture(t, true)
	selection := Selection{FromPart: 20770, ToPart: 20785}
	type cachedFile struct {
		builtUpdated int64
		data         []byte
	}
	cache := map[[2]int64]cachedFile{} // the marks table's built_updated and data, by Part and file key
	scannedRows := 0
	// readChanged is the driver's ReadChanged with the cache: the marks carry built_updated, the current
	// cached files are taken, the rest read from their rows, and the cacheable built files kept.
	readChanged := func(now int64) ChangedFiles {
		currentMarks := slices.Clone(marks)
		for position, mark := range currentMarks {
			currentMarks[position].BuiltUpdated = cache[[2]int64{mark.Part, mark.FileKey}].builtUpdated
		}
		plan := frame.PlanChangedFiles(currentMarks, selection, "", nil)
		cachedContents := map[FileMark][]byte{}
		for _, mark := range plan.Send {
			if mark.HasCurrentCache() {
				cachedContents[mark] = cache[[2]int64{mark.Part, mark.FileKey}].data
			}
		}
		scanned := scanRanges(table7, frame.AggregateRangesOf(7, plan.UncachedFiles(cachedContents)))
		scannedRows = len(scanned)
		answer, builtContents, err := frame.ChangedFilesOfPlan(plan, scanned, cachedContents, selection, now)
		if err != nil {
			t.Fatal(err)
		}
		for mark, content := range builtContents {
			if frame.IsCacheable(mark, now) {
				cache[[2]int64{mark.Part, mark.FileKey}] = cachedFile{builtUpdated: mark.Updated, data: content}
			}
		}
		return answer
	}

	// At 540 the days marked at 500 changed within TargetLag (60): only Monday (100) is kept.
	readChanged(540)
	if len(cache) != 1 || cache[[2]int64{20773, 0}].builtUpdated != 100 {
		t.Fatalf("cache at 540: %+v", cache)
	}
	// At 1_000 every day is settled: a first read builds and keeps them all.
	first := readChanged(1_000)
	if len(cache) != 3 || scannedRows == 0 {
		t.Fatalf("cache at 1000: %d files after scanning %d rows", len(cache), scannedRows)
	}
	// A new device reads the same files from the cache, without a row.
	fromCache := readChanged(1_000)
	if scannedRows != 0 || !reflect.DeepEqual(rowsByDayOf(t, frame, fromCache), map[int64]int{20773: 1, 20775: 2, 20781: 1}) {
		t.Fatalf("cached read scanned %d rows, rows by day %v", scannedRows, rowsByDayOf(t, frame, fromCache))
	}
	for position := range first.Files {
		if !slices.Equal(first.Files[position].Content, fromCache.Files[position].Content) {
			t.Fatalf("file %v: the cached content differs from the built one", first.Files[position].Keys)
		}
	}
	// A write moves Wednesday's mark: its cache no longer matches, so its week's rows are read again.
	marks[1].Updated = 700
	readChanged(1_000)
	if scannedRows == 0 || cache[[2]int64{20775, 0}].builtUpdated != 700 {
		t.Fatalf("after Wednesday's write: scanned %d rows, cache %+v", scannedRows, cache[[2]int64{20775, 0}])
	}
}

// dayOnlyMarksFixture writes four lines in a week-spread frame without Keys, in table partition 7:
// the frame, the marks of the days they moved (Monday 20773 at 100, Wednesday 20775 and next Tuesday
// 20781 at 500) and the aggregate table, ascending.
func dayOnlyMarksFixture(t *testing.T, useFileCache bool) (*Frame, []FileMark, []AggregateRow) {
	t.Helper()
	table, err := Compile("part_test", 9, []Spec{{Name: "days", UseWeekSpread: true, UseFileCache: useFileCache, Projection: ProjectionOf((*partTestRecord).toDayOnlyFrames)}})
	if err != nil {
		t.Fatal(err)
	}
	frame := &table.Frames[0]
	if err := frame.CheckPackedKey("part_test"); err != nil {
		t.Fatal(err)
	}
	deltas := map[int64]map[int64][]int64{}
	for _, record := range []partTestRecord{
		{Date: 20773, ProductID: 5, Units: 3}, // week 2968, Monday
		{Date: 20775, ProductID: 5, Units: 2}, // week 2968, Wednesday
		{Date: 20775, ProductID: 9, Units: 4},
		{Date: 20781, ProductID: 9, Units: 1}, // week 2969, Tuesday
	} {
		lines, _ := frame.linesOf(unsafe.Pointer(&record))
		if err := frame.AddLines(deltas, 7, lines, 1); err != nil {
			t.Fatal(err)
		}
	}
	// The write marks each day it moved once, in order: Monday at 100, Wednesday and next Tuesday at 500.
	marks := frame.TouchedFiles(deltas)
	if len(marks) != 3 || marks[0] != (FileMark{Partition: 7, Part: 20773}) || marks[2].Part != 20781 {
		t.Fatalf("touched files %+v", marks)
	}
	for position := range marks {
		marks[position].Updated = map[int64]int64{20773: 100}[marks[position].Part]
		if marks[position].Updated == 0 {
			marks[position].Updated = 500
		}
	}
	var table7 []AggregateRow // the aggregate table of partition 7, ascending
	for partition, partitionDeltas := range deltas {
		for _, delta := range SortedDeltas(partitionDeltas) {
			table7 = append(table7, AggregateRow{Partition: partition, PackedKey: delta.PackedKey, Sums: delta.Sums})
		}
	}
	slices.SortFunc(table7, func(left, right AggregateRow) int {
		return cmp.Or(cmp.Compare(left.Partition, right.Partition), cmp.Compare(left.PackedKey, right.PackedKey))
	})
	return frame, marks, table7
}

// scanRanges is a driver's read of the aggregate ranges: the rows of the table in them, ascending.
func scanRanges(aggregateTable []AggregateRow, ranges []AggregateRange) []AggregateRow {
	scanned := []AggregateRow{}
	for _, row := range aggregateTable {
		if slices.ContainsFunc(ranges, func(aggregateRange AggregateRange) bool {
			return row.Partition == aggregateRange.Partition && row.PackedKey >= aggregateRange.FromKey && row.PackedKey <= aggregateRange.ToKey
		}) {
			scanned = append(scanned, row)
		}
	}
	return scanned
}

// rowsByDayOf decodes an answer of a frame named by the day alone: rows per day, 0 for an empty file.
func rowsByDayOf(t *testing.T, frame *Frame, answer ChangedFiles) map[int64]int {
	t.Helper()
	rowsByDay := map[int64]int{}
	for _, changed := range answer.Files {
		if len(changed.Keys) != 1 {
			t.Fatalf("file keys %v, expected [day]", changed.Keys)
		}
		rowsByDay[changed.Keys[0]] = 0
		if changed.Content != nil {
			file, err := DecodeFile(changed.Content, len(frame.Rows), frame.SumsCount)
			if err != nil {
				t.Fatal(err)
			}
			rowsByDay[changed.Keys[0]] = len(file.Rows[0])
		}
	}
	return rowsByDay
}

// TestTouchedFilesOfKeys: a frame with Keys marks the file of each Keys value, its file key the Keys
// packed as the packed key's leading bits; its plan's ranges cover that file's rows only.
func TestTouchedFilesOfKeys(t *testing.T) {
	frame := compilePartTestFrame(t, false) // Part Date (the day), Key SiteID, Row ProductID (20 bits)
	deltas := map[int64]map[int64][]int64{}
	for _, record := range []partTestRecord{{Date: 20775, SiteID: 2, ProductID: 7, Units: 3, Status: 1}, {Date: 20775, SiteID: 2, ProductID: 8, Units: 1, Status: 1}} {
		lines, _ := frame.linesOf(unsafe.Pointer(&record))
		if err := frame.AddLines(deltas, 4, lines, 1); err != nil {
			t.Fatal(err)
		}
	}
	marks := frame.TouchedFiles(deltas)
	if len(marks) != 1 || marks[0] != (FileMark{Partition: 4, Part: 20775, FileKey: 2}) || !slices.Equal(frame.keysOfFileKey(2), []int64{2}) {
		t.Fatalf("touched files %+v", marks)
	}
	ranges := frame.AggregateRangesOf(4, marks)
	if len(ranges) != 1 || ranges[0].FromKey != 2<<20 || ranges[0].ToKey != 2<<20|(1<<20-1) {
		t.Fatalf("ranges %+v", ranges)
	}
}

// TestPartWidths: a Part value or a table partition past its bits fails the write, and the partition
// keeps the high bits.
func TestPartWidths(t *testing.T) {
	frame := compilePartTestFrame(t, true)
	line := Line{1, 7, 10, 20775} // SiteID, ProductID, Units, Date
	partition, slot, err := frame.PartitionOf(7, line)
	if err != nil {
		t.Fatal(err)
	}
	if partition != 7<<13|2968 || slot != 2 {
		t.Fatalf("partition %d slot %d", partition, slot)
	}
	if _, _, err := frame.PartitionOf(1<<18, line); err == nil {
		t.Fatal("a partition past the 18 bits an INT leaves must fail")
	}
	if _, _, err := frame.PartitionOf(7, Line{1, 7, 10, -1}); err == nil {
		t.Fatal("a negative day must fail")
	}
	if from, to := frame.PartitionsOf(7); from != 7<<13 || to != 7<<13|(1<<13-1) {
		t.Fatalf("partitions of 7: %d..%d", from, to)
	}
	if frame.StoredSumsCount() != 14 || !frame.StoredSumIsInt32(6) || frame.StoredSumIsInt32(7) {
		t.Fatal("Units must spread over 7 INT columns, the count over 7 BIGINT ones")
	}
}

type partInt32Frame struct {
	Date      int32 `frame:"part,15"`
	ProductID int32 `frame:"key"`
	Units     int32 `frame:"row"`
	Amount    int64 `frame:"sum"`
}

func (record *partTestRecord) toInt32Frames(lines []partInt32Frame) []partInt32Frame { return lines }

func TestPartDeclarationErrors(t *testing.T) {
	for _, test := range []struct {
		spec    Spec
		message string
	}{
		{Spec{Name: "a", UseWeekSpread: true, Projection: ProjectionOf((*partTestRecord).toInt32Frames)}, "int16 UnixDay"},
		{Spec{Name: "b", UseInt64Part: true, Projection: ProjectionOf((*aggregateTestRecord).toFrames)}, "without a Part"},
	} {
		_, err := Compile("part_test", 9, []Spec{test.spec})
		if err == nil || !strings.Contains(err.Error(), test.message) {
			t.Fatalf("frame %q: got %v, expected an error with %q", test.spec.Name, err, test.message)
		}
	}
}
