package dataframe

import (
	"cmp"
	"errors"
	"fmt"
	"hash/crc32"
	"reflect"
	"slices"
	"unsafe"
)

// ─────────────────────────────────────────────────────────────────────────────
// Derived frames: a frame read from another frame of the table instead of stored. It has no lines, no
// aggregate table and nothing on the write path. A read takes the source's rows, turns each into a row
// of the derived frame (Derivation), sums the rows that land on one row, and encodes the files with
// the derived frame's columns: fewer sums, narrower types, so smaller files to cache and send.
//
//	type SaleQuantityFrame struct {
//	    Date         int16 `frame:"part,13"`  // the source's Part, same field name and width
//	    ProductID    int32 `frame:"row"`
//	    SoldQuantity int32 `frame:"sum"`      // whole units of the source's float
//	}
//	db.DeriveFrame(func(source *SaleSummaryFrame, derived *SaleQuantityFrame) bool { … })
//
// Its Part and Keys are its source's (same field names and widths), filled before the function runs
// and kept whatever it does: a derived file is one source file, so it changes exactly when the source
// file does and reads the source's file marks. Its Rows may drop source Rows: rows landing on the same
// Rows values are summed. Each source row is derived on its own and then summed, so a rounding Derive
// rounds per source row (1.5 + 1.5 → 2 + 2). Only mariadbdriver keeps one, read through ReadChanged.
// ─────────────────────────────────────────────────────────────────────────────

// Derivation is a compiled derive function: from one row of the source frame, as its ToFrames struct,
// it fills a row of the derived frame's struct, or returns false to leave the row out.
type Derivation struct {
	sourceType reflect.Type
	// derived holds the derived frame struct's columns and fields.
	derived *Projection
	derive  func(source, derived unsafe.Pointer) bool
}

// DerivationOf compiles derive, from rows of a source frame struct S to rows of a derived frame struct
// D (tagged as a ToFrames struct). It panics on a struct it can't take, when the schema compiles.
func DerivationOf[S any, D any](derive func(source *S, derived *D) bool) *Derivation {
	return &Derivation{sourceType: reflect.TypeFor[S](), derived: projectionColumnsOf(reflect.TypeFor[D]()),
		derive: func(source, derived unsafe.Pointer) bool { return derive((*S)(source), (*D)(derived)) }}
}

// compileDerived compiles a derived spec against the table's stored frames.
func (table *Table) compileDerived(spec Spec) (Frame, error) {
	if spec.Derivation == nil || spec.DerivedFrom == "" {
		return Frame{}, errors.New("needs DerivedFrom and its Derivation")
	}
	if spec.Keys != nil || spec.Rows != nil || spec.Sums != nil || spec.Part != nil || spec.LinesOf != nil || spec.Projection != nil ||
		spec.Count || spec.UseInt64Part || spec.UseWeekSpread || spec.CompactOn != (CompactOn{}) {
		return Frame{}, errors.New("takes its columns from its Derivation's struct and its Part from its source: no Keys, Rows, Sums, Part, LinesOf, ToFrames, Count, UseInt64Part, UseWeekSpread or CompactOn")
	}
	source := table.FrameNamed(spec.DerivedFrom)
	if source == nil || source.Source != nil || source.projection == nil || source.Shared != nil {
		return Frame{}, fmt.Errorf("derives from %q, which must be a stored frame of the table declared by ToFrames, not shared", spec.DerivedFrom)
	}
	if source.projection.frameType != spec.Derivation.sourceType {
		return Frame{}, fmt.Errorf("derives rows of %v, but %q is made of %v", spec.Derivation.sourceType, source.Name, source.projection.frameType)
	}
	derived := spec.Derivation.derived
	isSameColumn := func(left, right Column) bool {
		return left.FieldName == right.FieldName && left.Bits == right.Bits && left.Kind == right.Kind
	}
	if (derived.Part == nil) != (source.Part == nil) || (derived.Part != nil && !isSameColumn(*derived.Part, *source.Part)) ||
		!slices.EqualFunc(derived.Keys, source.Keys, isSameColumn) {
		return Frame{}, fmt.Errorf("must keep the Part and Keys of %q: same field names, types and widths", source.Name)
	}
	if len(derived.Rows) > MaxRowColumns || len(derived.Sums) == 0 {
		return Frame{}, fmt.Errorf("needs 1 to %d Rows and at least one Sum", MaxRowColumns)
	}
	if slices.ContainsFunc(derived.Rows, func(column Column) bool { return column.IsFloat }) {
		return Frame{}, errors.New("Rows must be integers")
	}
	frame := Frame{Name: spec.Name, Index: len(table.DerivedFrames), Keys: derived.Keys, Rows: derived.Rows, Sums: derived.Sums,
		SumsCount: len(derived.Sums), UsesZeroSumsMask: spec.UseZeroSumsMask, IsProjected: true, Part: derived.Part,
		UsesWeekSpread: source.UsesWeekSpread, UsesFileCache: spec.UseFileCache, Source: source, derivation: spec.Derivation}
	if frame.UsesZeroSumsMask && frame.SumsCount > MaxMaskedSums {
		return Frame{}, fmt.Errorf("sums %d columns: UseZeroSumsMask takes at most %d", frame.SumsCount, MaxMaskedSums)
	}
	// Its files change with its own layout, its Version (Derive's logic) and everything its source's
	// shape names: all three make another generation.
	frame.Shape = fmt.Sprintf("%08x", crc32.ChecksumIEEE([]byte(shapeOf(frame, spec.Version)+"|derived-from:"+source.AggregateShape())))
	return frame, nil
}

// fileRow is one row of a file as ChangedFilesOfPlan lays it out: its Part, Keys and Rows values and
// its sums.
type fileRow struct {
	Part      int64
	Keys      []int64
	RowValues []int64
	Sums      []int64
}

// fileRowsOf turns the aggregate rows of a read (ascending; a derived frame's are its source's) into
// the frame's file rows, ascending by Part, Keys and Rows, rows whose sums are all zero left out.
func (frame *Frame) fileRowsOf(aggregateRows []AggregateRow, selection Selection) ([]fileRow, error) {
	if frame.Source != nil {
		return frame.derivedRowsOf(frame.Source.partRowsOf(aggregateRows, selection))
	}
	rows := make([]fileRow, 0, len(aggregateRows))
	for _, aggregateRow := range frame.partRowsOf(aggregateRows, selection) {
		if slices.ContainsFunc(aggregateRow.Sums, func(sum int64) bool { return sum != 0 }) {
			keys, rowValues := frame.unpackKey(aggregateRow.PackedKey)
			rows = append(rows, fileRow{Part: aggregateRow.Part, Keys: keys, RowValues: rowValues, Sums: aggregateRow.Sums})
		}
	}
	return rows, nil
}

// derivedRowsOf derives the source's rows (partRowsOf's, one per Part value): each is set into the
// source struct, the derived struct gets the source's Part and Keys, Derive fills the rest, and the
// derived rows landing on the same Part, Keys and Rows are summed.
func (frame *Frame) derivedRowsOf(sourceRows []AggregateRow) ([]fileRow, error) {
	source, derivation := frame.Source, frame.derivation
	sourceFields, derivedFields := source.projection.fields, derivation.derived.fields
	sourceValue, derivedValue := reflect.New(source.projection.frameType), reflect.New(derivation.derived.frameType)
	sourcePointer, derivedPointer := sourceValue.UnsafePointer(), derivedValue.UnsafePointer()
	sourceKeyCount, sourceRowCount, sourceSumCount := len(source.Keys), len(source.Rows), len(source.Sums)
	derivedKeyCount, derivedRowCount := len(frame.Keys), len(frame.Rows)

	rowByToken := map[string]*fileRow{}
	line := make(Line, len(derivedFields))
	for _, sourceRow := range sourceRows {
		if !slices.ContainsFunc(sourceRow.Sums, func(sum int64) bool { return sum != 0 }) {
			continue
		}
		keys, rowValues := source.unpackKey(sourceRow.PackedKey)
		sourceValue.Elem().SetZero()
		derivedValue.Elem().SetZero()
		for position, value := range keys {
			sourceFields[position].write(sourcePointer, value)
			derivedFields[position].write(derivedPointer, value)
		}
		for position, value := range rowValues {
			sourceFields[sourceKeyCount+position].write(sourcePointer, value)
		}
		// The source's record count, when it keeps one, has no field: only its Sums are set.
		for position := range sourceSumCount {
			sourceFields[sourceKeyCount+sourceRowCount+position].write(sourcePointer, sourceRow.Sums[position])
		}
		if source.Part != nil {
			sourceFields[len(sourceFields)-1].write(sourcePointer, sourceRow.Part)
			derivedFields[len(derivedFields)-1].write(derivedPointer, sourceRow.Part)
		}
		if !derivation.derive(sourcePointer, derivedPointer) {
			continue
		}
		for position, field := range derivedFields {
			value, err := field.read(derivedPointer)
			if err != nil {
				return nil, fmt.Errorf("dataframe: derived frame %q %v %w", frame.Name, derivation.derived.frameType, err)
			}
			line[position] = value
		}
		// The Part and Keys stay the source's, whatever Derive wrote over them.
		copy(line, keys)
		if source.Part != nil {
			line[len(line)-1] = sourceRow.Part
		}
		if err := frame.checkLine(line); err != nil {
			return nil, fmt.Errorf("dataframe: derived frame %q %w", frame.Name, err)
		}
		derivedRowValues := line[derivedKeyCount : derivedKeyCount+derivedRowCount]
		token := fmt.Sprint(sourceRow.Part, keys, derivedRowValues)
		row := rowByToken[token]
		if row == nil {
			row = &fileRow{Part: sourceRow.Part, Keys: keys, RowValues: slices.Clone(derivedRowValues), Sums: make([]int64, frame.SumsCount)}
			rowByToken[token] = row
		}
		for position, value := range line[derivedKeyCount+derivedRowCount : derivedKeyCount+derivedRowCount+frame.SumsCount] {
			row.Sums[position] += value
		}
	}

	rows := make([]fileRow, 0, len(rowByToken))
	for _, row := range rowByToken {
		if slices.ContainsFunc(row.Sums, func(sum int64) bool { return sum != 0 }) {
			rows = append(rows, *row)
		}
	}
	slices.SortFunc(rows, func(left, right fileRow) int {
		return cmp.Or(cmp.Compare(left.Part, right.Part), slices.Compare(left.Keys, right.Keys), slices.Compare(left.RowValues, right.RowValues))
	})
	return rows, nil
}
