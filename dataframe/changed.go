package dataframe

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ivanjoz/genix-orm/utils"
)

// ─────────────────────────────────────────────────────────────────────────────
// Changed files: a client (the browser) keeps raw frame files and asks for the ones
// that changed since its copies. It sends, per file it holds, the snapshot and the
// slot of its copy, and the generation they are of; ReadChanged answers the selected
// files it must replace:
//
//   - every file when the generation differs (a rebuild), or one it doesn't hold;
//   - a copy on slot 0 (made before any run created the file);
//   - a copy whose slot moved past it in the versions file (a run rewrote the file,
//     or another file on the same slot);
//   - a copy a record written since the last run touches: those files go out moved
//     to now, as a fresh Read does, so the client is as current as the records.
//
// The rest go out as the bytes stored. A copy at snapshot S holds every write up to
// S; a later one was taken by a run (which raised the file's slot to its target,
// past S, before moving the snapshot) or is still among the records written after
// it (whose Updated ≥ S). Nothing is missed.
//
// Wire (the HTTP body the client reads): a ChangedFiles as a self-describing colbin message, which
// genix-orm's db.FrameQuery.ExecChanged encodes. colbin writes no zero value, so a table frame's
// files (slot 0) carry no slot.
//
// The held files travel in the query string, ParseHeldFiles:
//
//	<keys>.<snapshot>[.<slot>],…    keys '_'-joined decimal, snapshot and slot decimal; no slot is 0
// ─────────────────────────────────────────────────────────────────────────────

// HeldFile is a file a client holds: its Keys, and the snapshot and slot of its copy.
type HeldFile struct {
	Keys     []int64
	Snapshot int64
	Slot     uint8
}

// ChangedFile is a file the client must replace. A nil Content is a file without rows. Slot is 0 on a
// table frame (no versions file).
type ChangedFile struct {
	Keys     []int64 `cb:"1"`
	Snapshot int64   `cb:"2"`
	Slot     uint8   `cb:"3"`
	Content  []byte  `cb:"4"`
}

// ChangedFiles is a ReadChanged answer: the generation the files are of, the frame's columns (what
// the files decode with), its snapshot w and the files to replace. The generation is the build's on
// an S3 frame and the aggregate table's shape (AggregateShape) on a table frame: either way, another
// one than the client's drops every file it holds.
type ChangedFiles struct {
	Generation     string        `cb:"1"`
	RowColumnCount uint8         `cb:"2"`
	SumsCount      uint8         `cb:"3"`
	Snapshot       int64         `cb:"4"`
	Files          []ChangedFile `cb:"5"`
}

// ReadChanged answers the selected files of one partition the client must replace (above).
// heldGeneration and held describe the client's copies; now is the read's moment, the snapshot of the
// files it moves. It compacts the partition first when it must or is due (compact.go).
func ReadChanged(table *Table, frame *Frame, backend Backend, store utils.FileStore, partition int64, selection Selection, heldGeneration string, held []HeldFile, now time.Time) (ChangedFiles, error) {
	readName := fmt.Sprintf("dataframe: %s frame %q partition %d", table.Name, frame.Name, partition)
	if err := frame.checkSelection(readName, selection); err != nil {
		return ChangedFiles{}, err
	}
	readMoment := utils.SUnixTimeOf(now)
	isCompacted := false
	for attempt := 1; ; attempt++ {
		state, err := backend.ReadState(frame, partition)
		if err != nil {
			return ChangedFiles{}, err
		}
		if frame.needsRebuild(state, now) {
			if isCompacted {
				return ChangedFiles{}, fmt.Errorf("%s: %w", readName, ErrFrameNotBuilt)
			}
			if err := table.rebuildBeforeRead(backend, store, frame, partition, state, now); err != nil {
				return ChangedFiles{}, fmt.Errorf("%s: %w", readName, err)
			}
			isCompacted = true
			continue
		}
		versions, _, err := readVersions(store, table.versionsKeyOf(partition))
		if err != nil {
			return ChangedFiles{}, err
		}
		histories, err := backend.PartitionHistoriesWrittenAfter(partition, state.Snapshot)
		if err != nil {
			return ChangedFiles{}, err
		}
		if !isCompacted && frame.isCompactDue(state, histories, now) {
			isCompacted = true
			if table.compactDueFrame(backend, store, frame, partition, state, now) {
				continue
			}
		}
		fileKeys, err := frame.selectedFileKeys(store, state.Generation, partition, selection)
		if err != nil {
			return ChangedFiles{}, fmt.Errorf("%s: %w", readName, err)
		}
		// The last write since w each file was touched by; a file a write creates is not listed yet.
		lastWriteByFileKey := map[string]int64{}
		fileKeyOf := frame.newFileKeyCache(state.Generation)
		for _, history := range histories {
			for _, fileKey := range fileKeyOf.filesOfHistory(history, state.Snapshot, math.MaxInt64) {
				lastWriteByFileKey[fileKey] = max(lastWriteByFileKey[fileKey], history.updated)
			}
		}
		for fileKey := range lastWriteByFileKey {
			if selection.matchesFile(frame, state.Generation, partition, fileKey) && !slices.Contains(fileKeys, fileKey) {
				fileKeys = append(fileKeys, fileKey)
			}
		}

		// The held copies count as selected too: a slot-0 copy of a file no run created (its records
		// left it before the next run) is in no listing and touched by no write any more, and must
		// still be answered as empty.
		heldByFileKey := map[string]HeldFile{}
		if heldGeneration == state.Generation {
			for _, heldFile := range held {
				if len(heldFile.Keys) != len(frame.Keys) || !selection.matches(heldFile.Keys) {
					continue
				}
				fileKey := frame.fileKeyOf(state.Generation, partition, heldFile.Keys)
				heldByFileKey[fileKey] = heldFile
				if !slices.Contains(fileKeys, fileKey) {
					fileKeys = append(fileKeys, fileKey)
				}
			}
		}
		var sentKeys []string
		for _, fileKey := range fileKeys {
			heldFile, isHeld := heldByFileKey[fileKey]
			lastWrite, isTouched := lastWriteByFileKey[fileKey]
			if !isHeld || versions.SlotTime(heldFile.Slot) > heldFile.Snapshot || (isTouched && lastWrite >= heldFile.Snapshot) {
				sentKeys = append(sentKeys, fileKey)
			}
		}

		loaded, err := loadFiles(store, frame, sentKeys, state.Snapshot)
		if err != nil {
			return ChangedFiles{}, err
		}
		table.moveRecords(frame, state.Generation, histories, loaded, math.MaxInt64)
		// A run that moved w meanwhile wrote files this read took as of the old w.
		stateAfter, err := backend.ReadState(frame, partition)
		if err != nil {
			return ChangedFiles{}, err
		}
		if stateAfter != state {
			if attempt == maxReadAttempts {
				return ChangedFiles{}, fmt.Errorf("%s: the frame kept moving while it was read: retry", readName)
			}
			continue
		}

		answer := ChangedFiles{Generation: state.Generation, RowColumnCount: uint8(len(frame.Rows)), SumsCount: uint8(frame.SumsCount),
			Snapshot: state.Snapshot, Files: make([]ChangedFile, len(sentKeys))}
		for i, fileKey := range sentKeys {
			keys, _ := frame.keysOfFile(state.Generation, partition, fileKey)
			changed := ChangedFile{Keys: keys, Slot: loaded.slotByFileKey[fileKey]}
			switch _, isTouched := lastWriteByFileKey[fileKey]; {
			case isTouched:
				file := loaded.rowsByFileKey[fileKey].fileAt(readMoment, frame)
				file.Slot, changed.Snapshot = changed.Slot, readMoment
				if file.rowCount() > 0 {
					changed.Content = EncodeFile(file)
				}
			case loaded.contentByFileKey[fileKey] == nil:
				changed.Snapshot = readMoment // no file: no rows as of now, re-asked until a run creates it
			default:
				changed.Snapshot, changed.Content = loaded.snapshotByFileKey[fileKey], loaded.contentByFileKey[fileKey]
			}
			answer.Files[i] = changed
		}
		slices.SortFunc(answer.Files, func(a, b ChangedFile) int { return slices.Compare(a.Keys, b.Keys) })
		return answer, nil
	}
}

// ParseHeldFiles reads the held files of a query string ("<keys>.<snapshot>[.<slot>],…", keys
// '_'-joined; no slot is slot 0). "" is none.
func ParseHeldFiles(text string) ([]HeldFile, error) {
	if text == "" {
		return nil, nil
	}
	var held []HeldFile
	for _, part := range strings.Split(text, ",") {
		fields := strings.Split(part, ".")
		if len(fields) != 2 && len(fields) != 3 {
			return nil, fmt.Errorf("dataframe: held file %q is not <keys>.<snapshot>[.<slot>]", part)
		}
		heldFile := HeldFile{}
		for _, keyText := range strings.Split(fields[0], "_") {
			key, err := strconv.ParseInt(keyText, 10, 64)
			if err != nil || key < 0 {
				return nil, fmt.Errorf("dataframe: held file %q has a bad key", part)
			}
			heldFile.Keys = append(heldFile.Keys, key)
		}
		snapshot, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("dataframe: held file %q has a bad snapshot", part)
		}
		heldFile.Snapshot = snapshot
		if len(fields) == 3 {
			slot, err := strconv.ParseUint(fields[2], 10, 8)
			if err != nil || slot == 0 {
				return nil, fmt.Errorf("dataframe: held file %q has a bad slot", part)
			}
			heldFile.Slot = uint8(slot)
		}
		held = append(held, heldFile)
	}
	return held, nil
}

// FormatHeldFiles writes held files as ParseHeldFiles reads them (Go clients and tests).
func FormatHeldFiles(held []HeldFile) string {
	parts := make([]string, len(held))
	for i, heldFile := range held {
		keyTexts := make([]string, len(heldFile.Keys))
		for k, key := range heldFile.Keys {
			keyTexts[k] = strconv.FormatInt(key, 10)
		}
		parts[i] = strings.Join(keyTexts, "_") + "." + strconv.FormatInt(heldFile.Snapshot, 10)
		if heldFile.Slot != 0 {
			parts[i] += "." + strconv.Itoa(int(heldFile.Slot))
		}
	}
	return strings.Join(parts, ",")
}
