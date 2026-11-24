package db

import (
	"fmt"
	"reflect"
	"slices"
	"sync"

	"github.com/ivanjoz/genix-orm/dataframe"
)

// SharedFrame is a DataFrame several tables write into one aggregate table, `__frame_<Name>`
// (mariadbdriver, pgdriver). It is declared once, by DeclareSharedFrame, and each table names it in a
// DataFrame with Shared, its own ToFrames (appending the same frame struct) and the values of OwnerRow
// it writes (OwnedRows). Every table's rows land in the same files, so a read through any of them
// answers the sum of all; a rebuild of one table deletes and recomputes only the rows it owns.
type SharedFrame struct {
	Name string
	// Version is the layout's: bumping it recreates the aggregate table and every table refills its
	// rows. A table's own ToFrames logic is versioned by its DataFrame.Version, which refills only its
	// rows.
	Version         int
	UseZeroSumsMask bool
	UseWeekSpread   bool
	UseFileCache    bool
	// OwnerRow is the frame struct's Rows field whose value says which table wrote a row.
	OwnerRow string

	frameType reflect.Type
	owners    *sharedFrameOwners
}

// sharedFrameOwners is the table owning each OwnerRow value, filled as the tables compile.
type sharedFrameOwners struct {
	mutex             sync.Mutex
	tableByOwnerValue map[int64]string
}

// DeclareSharedFrame declares a frame several tables write, made of the frame struct F:
//
//	var CashDocumentsFrame = db.DeclareSharedFrame[CashDocumentFrame](db.SharedFrame{
//		Name: "cash-documents", Version: 1, UseWeekSpread: true, OwnerRow: "Kind"})
func DeclareSharedFrame[F any](declaration SharedFrame) *SharedFrame {
	return &SharedFrame{Name: declaration.Name, Version: declaration.Version, UseZeroSumsMask: declaration.UseZeroSumsMask,
		UseWeekSpread: declaration.UseWeekSpread, UseFileCache: declaration.UseFileCache, OwnerRow: declaration.OwnerRow,
		frameType: reflect.TypeFor[F](), owners: &sharedFrameOwners{tableByOwnerValue: map[int64]string{}}}
}

// ResolveShared is the frame a table compiles: a member of a shared frame takes its Name and flags from
// it. It refuses a member that sets them itself, has no ToFrames or OwnedRows, appends another frame
// struct, or owns a value another table owns. A frame that isn't shared is returned as it is.
func (frame DataFrame) ResolveShared(tableName string) (DataFrame, error) {
	shared := frame.Shared
	if shared == nil {
		return frame, nil
	}
	if frame.Name != "" || frame.Keys != nil || frame.Rows != nil || frame.Sums != nil || frame.Count || frame.Part != nil ||
		frame.UseZeroSumsMask || frame.UseWeekSpread || frame.UseFileCache || frame.UseInt64Part || frame.DerivedFrom != "" || frame.Derive != nil {
		return frame, fmt.Errorf("shared frame %q takes its name and flags from its SharedFrame: declare only ToFrames, Version and OwnedRows", shared.Name)
	}
	if shared.owners == nil {
		return frame, fmt.Errorf("shared frame %q must be declared with DeclareSharedFrame", shared.Name)
	}
	if frame.ToFrames == nil || len(frame.OwnedRows) == 0 {
		return frame, fmt.Errorf("shared frame %q needs ToFrames and OwnedRows", shared.Name)
	}
	if frame.ToFrames.FrameType() != shared.frameType {
		return frame, fmt.Errorf("shared frame %q is made of %v, but ToFrames appends %v", shared.Name, shared.frameType, frame.ToFrames.FrameType())
	}
	shared.owners.mutex.Lock()
	defer shared.owners.mutex.Unlock()
	for _, value := range frame.OwnedRows {
		if owner, isOwned := shared.owners.tableByOwnerValue[value]; isOwned && owner != tableName {
			return frame, fmt.Errorf("shared frame %q: %s %d is owned by %q", shared.Name, shared.OwnerRow, value, owner)
		}
	}
	for _, value := range frame.OwnedRows {
		shared.owners.tableByOwnerValue[value] = tableName
	}
	frame.Name, frame.UseZeroSumsMask, frame.UseWeekSpread, frame.UseFileCache = shared.Name, shared.UseZeroSumsMask, shared.UseWeekSpread, shared.UseFileCache
	frame.OwnedRows = slices.Clone(frame.OwnedRows)
	return frame, nil
}

// SharedSpec is the compiled frame's part in its shared frame (dataframe/shared.go), nil when the
// frame isn't shared.
func (frame DataFrame) SharedSpec() *dataframe.SharedSpec {
	if frame.Shared == nil {
		return nil
	}
	return &dataframe.SharedSpec{LayoutVersion: frame.Shared.Version, OwnerRow: frame.Shared.OwnerRow, OwnedValues: frame.OwnedRows}
}
