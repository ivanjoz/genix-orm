package dataframe

import (
	"cmp"
	"slices"
)

// File marks: how mariadbdriver tells which files of a frame changed without reading their aggregate
// rows (aggregate_table.go, "File marks"). A file is one Part value (0 without a Part) and one value of
// the Keys, which a mark keeps packed as the leading bits of the packed key (0 without Keys).

// FileMark is one file of a table partition and the SUnixTime it last changed.
type FileMark struct {
	Partition int64
	Part      int64
	FileKey   int64
	Updated   int64
	// BuiltUpdated is, on a frame with UseFileCache, the Updated its cached file was built at (0: none).
	// The cached file is current while it equals Updated (HasCurrentCache).
	BuiltUpdated int64
}

// HasCurrentCache says whether the mark's cached file is the file its rows give now.
func (mark FileMark) HasCurrentCache() bool {
	return mark.BuiltUpdated != 0 && mark.BuiltUpdated == mark.Updated
}

// IsCacheable says whether a file built now from its rows is kept in its mark: on a frame with
// UseFileCache, once it changed more than TargetLag ago. A file changing now (today's, under sales)
// would be replaced before a second client read it, so it is not written on every read; and a write
// stamped TargetLag ago has committed, so the rows read hold every change up to the mark.
func (frame *Frame) IsCacheable(mark FileMark, now int64) bool {
	return frame.UsesFileCache && mark.Updated < now-TargetLag
}

func compareFileMarks(left, right FileMark) int {
	return cmp.Or(cmp.Compare(left.Partition, right.Partition), cmp.Compare(left.Part, right.Part), cmp.Compare(left.FileKey, right.FileKey))
}

// rowBits is the width of the Rows in the packed key: a file key is the packed key shifted by it.
func (frame *Frame) rowBits() int {
	bits := 0
	for _, column := range frame.Rows {
		bits += column.Bits
	}
	return bits
}

// keysOfFileKey unpacks a file key into the file's Keys values. A derived frame's file keys are its
// source's (the same Keys), packed over the source's Rows.
func (frame *Frame) keysOfFileKey(fileKey int64) []int64 {
	if frame.Source != nil {
		return frame.Source.keysOfFileKey(fileKey)
	}
	keys, _ := frame.unpackKey(fileKey << frame.rowBits())
	return keys
}

// FileMarkRange is the inclusive Part and file-key ranges of the marks a selection reads. A frame
// without a Part has Part 0, one without Keys file key 0. With pinned Keys and a Keys[0] range the
// file-key range also spans unpinned files, which PlanChangedFiles drops.
func (frame *Frame) FileMarkRange(selection Selection) (fromPart, toPart, fromFileKey, toFileKey int64) {
	fromKey, toKey := frame.PackedKeyRange(selection)
	rowBits := frame.rowBits()
	if frame.Part != nil {
		fromPart, toPart = max(selection.FromPart, 0), max(selection.ToPart, 0)
	}
	return fromPart, toPart, fromKey >> rowBits, toKey >> rowBits
}

// TouchedFiles are the files the deltas of a write (AddLines) move, without their moment: what the
// write marks. A week-spread delta moves only the days whose sums it moves (MovesDay). Sorted, so two
// writes mark their shared files in the same order and never deadlock on them.
func (frame *Frame) TouchedFiles(deltas map[int64]map[int64][]int64) []FileMark {
	files := []FileMark{}
	rowBits := frame.rowBits()
	for partition, partitionDeltas := range deltas {
		basePartition, part := partition, int64(0)
		if frame.Part != nil {
			basePartition, part = partition>>frame.Part.Bits, partition&(int64(1)<<frame.Part.Bits-1)
		}
		for packedKey, sums := range partitionDeltas {
			if !slices.ContainsFunc(sums, func(sum int64) bool { return sum != 0 }) {
				continue
			}
			fileKey := packedKey >> rowBits
			if !frame.UsesWeekSpread {
				files = append(files, FileMark{Partition: basePartition, Part: part, FileKey: fileKey})
				continue
			}
			for slot := range WeekSpreadDays {
				if frame.MovesDay(sums, slot) {
					files = append(files, FileMark{Partition: basePartition, Part: firstDayOfWeek(part) + int64(slot), FileKey: fileKey})
				}
			}
		}
	}
	slices.SortFunc(files, compareFileMarks)
	return slices.Compact(files)
}

// ChangedFilesPlan is what a ReadChanged answers, decided from the file marks before any aggregate row
// is read: the marked files the client must receive, and its held files no mark names any more.
type ChangedFilesPlan struct {
	Generation string
	// Send are the marked files the client doesn't hold, or holds older than their mark, in file-keys
	// order.
	Send []FileMark
	// Dropped are held files (their file keys, FileKeysOf) without a mark: answered empty.
	Dropped     [][]int64
	isHeldToken map[string]bool
}

// PlanChangedFiles decides a ReadChanged from the marks of the selection's range (FileMarkRange). A
// held copy at snapshot S is current when its file's mark is not after S; every held copy of another
// generation (the aggregate's shape) is stale.
func (frame *Frame) PlanChangedFiles(marks []FileMark, selection Selection, heldGeneration string, held []HeldFile) ChangedFilesPlan {
	plan := ChangedFilesPlan{Generation: frame.AggregateShape(), isHeldToken: map[string]bool{}}
	heldSnapshots := map[string]int64{}
	if heldGeneration == plan.Generation {
		for _, heldFile := range held {
			heldSnapshots[keysToken(heldFile.Keys)] = heldFile.Snapshot
		}
	}
	isMarked := map[string]bool{}
	for _, mark := range marks {
		keys := frame.keysOfFileKey(mark.FileKey)
		if !selection.matches(keys) {
			continue
		}
		token := keysToken(frame.FileKeysOf(mark.Part, keys))
		isMarked[token] = true
		heldSnapshot, isHeld := heldSnapshots[token]
		if isHeld && heldSnapshot >= mark.Updated {
			continue
		}
		plan.isHeldToken[token] = isHeld
		plan.Send = append(plan.Send, mark)
	}
	for _, heldFile := range held {
		if token := keysToken(heldFile.Keys); !isMarked[token] && frame.isSelectedFile(heldFile.Keys, selection) {
			isMarked[token] = true
			plan.Dropped = append(plan.Dropped, heldFile.Keys)
		}
	}
	return plan
}

// AggregateRange is one range of an aggregate table: a partition_id and an inclusive packed-key range.
type AggregateRange struct {
	Partition, FromKey, ToKey int64
}

// AggregateRangesOf are the aggregate ranges holding the given files of a table partition: per file,
// its partition_id (its week, with a week spread) and the packed keys of its Keys. Deduplicated (the
// days of one week share a range) and ascending.
func (frame *Frame) AggregateRangesOf(basePartition int64, files []FileMark) []AggregateRange {
	rowBits := frame.rowBits()
	ranges := make([]AggregateRange, 0, len(files))
	for _, file := range files {
		partition := basePartition
		if frame.Part != nil {
			partValue := file.Part
			if frame.UsesWeekSpread {
				partValue, _ = WeekOfDay(partValue)
			}
			partition = basePartition<<frame.Part.Bits | partValue
		}
		fromKey := file.FileKey << rowBits
		ranges = append(ranges, AggregateRange{Partition: partition, FromKey: fromKey, ToKey: fromKey | (int64(1)<<rowBits - 1)})
	}
	slices.SortFunc(ranges, func(left, right AggregateRange) int {
		return cmp.Or(cmp.Compare(left.Partition, right.Partition), cmp.Compare(left.FromKey, right.FromKey))
	})
	return slices.Compact(ranges)
}

// ChangedFilesOfPlan answers a plan: each file to send with its content, a held one left without rows
// empty, a file without rows the client doesn't hold not at all, and the dropped files empty. A file
// in cachedContents (by its plan.Send mark) takes that content, an empty one meaning no rows; every
// other file is encoded from the aggregate rows of its range (AggregateRangesOf; a derived frame's are
// its source's, derived here), ascending, and returned in builtContents (empty: no rows) for the
// caller to cache. The answer carries the snapshot now − TargetLag: a write stamped just before now may
// commit after this read, and a snapshot below its stamp makes the next read resend its file.
func (frame *Frame) ChangedFilesOfPlan(plan ChangedFilesPlan, aggregateRows []AggregateRow, cachedContents map[FileMark][]byte, selection Selection, now int64) (answer ChangedFiles, builtContents map[FileMark][]byte, err error) {
	snapshot := now - TargetLag
	answer = ChangedFiles{Generation: plan.Generation, RowColumnCount: uint8(len(frame.Rows)), SumsCount: uint8(frame.SumsCount), Snapshot: snapshot}
	builtContents = map[FileMark][]byte{}
	fileRows, err := frame.fileRowsOf(aggregateRows, selection)
	if err != nil {
		return ChangedFiles{}, nil, err
	}
	// A range holds every day of its week: the files not sent are grouped too, and left out below.
	fileByToken := map[string]*File{}
	for _, row := range fileRows {
		token := keysToken(frame.FileKeysOf(row.Part, row.Keys))
		file := fileByToken[token]
		if file == nil {
			file = &File{Snapshot: snapshot, Slot: 1, Rows: make([][]int64, len(frame.Rows)), Sums: make([][]int64, frame.SumsCount), UsesZeroSumsMask: frame.UsesZeroSumsMask}
			fileByToken[token] = file
		}
		for position, value := range row.RowValues {
			file.Rows[position] = append(file.Rows[position], value)
		}
		for position, sum := range row.Sums {
			file.Sums[position] = append(file.Sums[position], sum)
		}
	}
	for _, mark := range plan.Send {
		fileKeys := frame.FileKeysOf(mark.Part, frame.keysOfFileKey(mark.FileKey))
		token := keysToken(fileKeys)
		content, isCached := cachedContents[mark]
		if !isCached {
			content = []byte{}
			if file := fileByToken[token]; file != nil {
				content = EncodeFile(*file)
			}
			builtContents[mark] = content
		}
		if len(content) == 0 && !plan.isHeldToken[token] {
			continue
		}
		changed := ChangedFile{Keys: fileKeys, Snapshot: snapshot, Slot: 1}
		if len(content) > 0 {
			changed.Content = content
		}
		answer.Files = append(answer.Files, changed)
	}
	for _, droppedKeys := range plan.Dropped {
		answer.Files = append(answer.Files, ChangedFile{Keys: droppedKeys, Snapshot: snapshot, Slot: 1})
	}
	return answer, builtContents, nil
}

// UncachedFiles are the plan's files to send without a cached content: the ones whose aggregate rows
// a ReadChanged reads.
func (plan ChangedFilesPlan) UncachedFiles(cachedContents map[FileMark][]byte) []FileMark {
	uncached := make([]FileMark, 0, len(plan.Send))
	for _, mark := range plan.Send {
		if _, isCached := cachedContents[mark]; !isCached {
			uncached = append(uncached, mark)
		}
	}
	return uncached
}
