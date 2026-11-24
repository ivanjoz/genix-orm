package dataframe

import (
	"errors"
	"fmt"
	"slices"
)

// ─────────────────────────────────────────────────────────────────────────────
// Shared frames (SQL drivers): several tables write one aggregate table (genix-orm db.SharedFrame).
// Each table compiles its own Frame of the same frame struct, so its write path, its reads and its
// aggregate rows work as any frame's; what differs is ownership. One of the Rows, the OwnerRow, says
// which table wrote a row: each table writes only its OwnedValues, so two tables never touch the same
// aggregate row, and a rebuild of one deletes and recomputes only its rows (OwnerFilter).
//
// The aggregate table has two shapes: LayoutShape, the same for every table (columns, widths, the
// layout Version), and each table's AggregateShape, which adds its Version (its ToFrames logic).
// ─────────────────────────────────────────────────────────────────────────────

// SharedSpec makes a Spec one table's part of a shared frame.
type SharedSpec struct {
	// LayoutVersion is the shared frame's Version.
	LayoutVersion int
	// OwnerRow names the Rows field whose value says which table wrote a row.
	OwnerRow string
	// OwnedValues are the OwnerRow values this table writes.
	OwnedValues []int64
}

// SharedFrame is a compiled frame's part in a shared frame.
type SharedFrame struct {
	// OwnerRowIndex is the OwnerRow's position in Frame.Rows.
	OwnerRowIndex int
	OwnedValues   []int64
	// LayoutShape is the aggregate table's shape, the same for every table writing it.
	LayoutShape string
}

// compileShared checks a shared frame's ownership: it is declared by ToFrames, its OwnerRow is one of
// its Rows, and every owned value fits the row's packed-key width.
func compileShared(frame Frame, spec Spec) (*SharedFrame, error) {
	if spec.Projection == nil {
		return nil, errors.New("is shared: it must be declared by ToFrames")
	}
	ownerRowIndex := slices.IndexFunc(frame.Rows, func(row Column) bool { return row.FieldName == spec.Shared.OwnerRow })
	if ownerRowIndex < 0 {
		return nil, fmt.Errorf("is shared by its row %q, which its frame struct has not", spec.Shared.OwnerRow)
	}
	if len(spec.Shared.OwnedValues) == 0 {
		return nil, errors.New("is shared but owns no value of its OwnerRow")
	}
	ownerBits := frame.Rows[ownerRowIndex].Bits
	for _, value := range spec.Shared.OwnedValues {
		if value < 0 || value >= int64(1)<<ownerBits {
			return nil, fmt.Errorf("owns %s %d, past its %d-bit width", spec.Shared.OwnerRow, value, ownerBits)
		}
	}
	return &SharedFrame{OwnerRowIndex: ownerRowIndex, OwnedValues: slices.Clone(spec.Shared.OwnedValues),
		LayoutShape: frame.aggregateShapeOf(shapeOf(frame, spec.Shared.LayoutVersion))}, nil
}

// checkOwnedLine refuses a line of a shared frame holding an OwnerRow value its table doesn't own.
func (frame *Frame) checkOwnedLine(line Line) error {
	if frame.Shared == nil {
		return nil
	}
	ownerColumn := frame.Rows[frame.Shared.OwnerRowIndex]
	ownerValue := line[len(frame.Keys)+frame.Shared.OwnerRowIndex]
	if !slices.Contains(frame.Shared.OwnedValues, ownerValue) {
		return fmt.Errorf("holds %s %d, which its table does not own (it owns %v)", ownerColumn.FieldName, ownerValue, frame.Shared.OwnedValues)
	}
	return nil
}

// OwnerFilter is how a shared frame's packed key holds its OwnerRow: (packed_key >> shift) & mask is
// the row's owner value, to be one of OwnedValues for the rows this table owns.
func (frame *Frame) OwnerFilter() (shift int, mask int64, ownedValues []int64) {
	columns := frame.keyColumns()
	ownerPosition := len(frame.Keys) + frame.Shared.OwnerRowIndex
	for _, column := range columns[ownerPosition+1:] {
		shift += column.Bits
	}
	return shift, int64(1)<<columns[ownerPosition].Bits - 1, frame.Shared.OwnedValues
}
