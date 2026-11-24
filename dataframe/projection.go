package dataframe

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unsafe"
)

// ─────────────────────────────────────────────────────────────────────────────
// Projection: a frame declared by a typed method instead of the record's columns. The
// method turns a record into the frame's lines, one struct each, whose fields carry
// their role in a tag:
//
//	type SaleSummaryFrame struct {
//	    Date       int16 `frame:"key"`  // the file
//	    ProductID  int32 `frame:"row"`  // the row inside it
//	    SubDivisor int16 `frame:"row"`
//	    AmountPEN  int32 `frame:"sum"`  // what the row adds up
//	}
//	func (e *SaleOrder) ToSaleSummaryFrames(lines []SaleSummaryFrame) []SaleSummaryFrame
//
// The method appends the record's lines to the slice it is given and returns it: a
// rebuild hands every record the same buffer, emptied, so turning a partition into
// lines allocates nothing per record. It must not keep the slice. Keys, Rows and Sums
// follow the field order. The method must be pure: it is called on what the record
// held before a write and on what it holds after it, and the frame subtracts one from
// the other. A change of its logic needs the frame's Version bumped.
// ─────────────────────────────────────────────────────────────────────────────

// Projection is a compiled ToFrames method: the frame's columns, taken from the frame struct, and how
// to turn a record into lines. A Spec with a Projection takes its columns and its LinesOf from it.
type Projection struct {
	Keys []Column
	Rows []Column
	Sums []Column
	// Part is the field tagged frame:"part,<bits>", nil when none.
	Part *Column
	// fields are the frame struct's tagged fields in line order: Keys, Rows, Sums, then the Part.
	fields []projectedField
	// frameType is the frame struct: a derived frame names it as its source's.
	frameType reflect.Type
	linesOf   func(record unsafe.Pointer) ([]Line, error)
	// newLineReader makes a lineReader that keeps its buffers from record to record (a rebuild's).
	newLineReader func() lineReader
}

// FrameType is the frame struct the ToFrames method appends.
func (projection *Projection) FrameType() reflect.Type { return projection.frameType }

// lineReader adds every line a record puts in a frame to sums, checked as LinesOf checks them, through
// buffers it keeps from record to record. It is not safe for concurrent use.
type lineReader func(record unsafe.Pointer, sums *lineSums) error

type projectedField struct {
	name   string
	offset uintptr
	kind   reflect.Kind
}

// ProjectionOf compiles method, a ToFrames method of the record R appending its lines as F structs.
// It panics on a frame struct it can't take, when the schema compiles.
func ProjectionOf[R any, F any](method func(*R, []F) []F) *Projection {
	frameType := reflect.TypeFor[F]()
	projection := projectionColumnsOf(frameType)

	// readFrame reads one frame struct into line.
	readFrame := func(framePointer unsafe.Pointer, line Line) error {
		for v, field := range projection.fields {
			value, err := field.read(framePointer)
			if err != nil {
				return fmt.Errorf("%v %w", frameType, err)
			}
			line[v] = value
		}
		return nil
	}
	// The write path's buffers: a record's frames are copied into its lines at once, so the slice the
	// method appends to is reused from call to call.
	framesPool := sync.Pool{New: func() any { return new([]F) }}
	projection.linesOf = func(record unsafe.Pointer) ([]Line, error) {
		buffer := framesPool.Get().(*[]F)
		defer framesPool.Put(buffer)
		frames := method((*R)(record), (*buffer)[:0])
		defer func() { clear(frames); *buffer = frames[:0] }()
		if len(frames) == 0 {
			return nil, nil
		}
		lineLength := len(projection.fields)
		// One backing array for every line of the record.
		backing := make([]int64, len(frames)*lineLength)
		lines := make([]Line, len(frames))
		for i := range frames {
			lines[i] = Line(backing[i*lineLength : (i+1)*lineLength : (i+1)*lineLength])
			if err := readFrame(unsafe.Pointer(&frames[i]), lines[i]); err != nil {
				return nil, err
			}
		}
		return lines, nil
	}
	projection.newLineReader = func() lineReader {
		var frames []F
		line := make(Line, len(projection.fields))
		return func(record unsafe.Pointer, sums *lineSums) error {
			frames = method((*R)(record), frames[:0])
			for i := range frames {
				if err := readFrame(unsafe.Pointer(&frames[i]), line); err != nil {
					return err
				}
				if err := sums.frame.checkLine(line); err != nil {
					return err
				}
				sums.add(line)
			}
			return nil
		}
	}
	return projection
}

// projectionColumnsOf reads a frame struct's tagged fields into a Projection's columns and fields,
// without a method. It panics on a frame struct it can't take, when the schema compiles.
func projectionColumnsOf(frameType reflect.Type) *Projection {
	projection := &Projection{frameType: frameType}
	if frameType.Kind() != reflect.Struct {
		panic(fmt.Sprintf("dataframe: a frame must be a struct, not %v", frameType))
	}
	var keyFields, rowFields, sumFields, partFields []projectedField
	for i := range frameType.NumField() {
		field := frameType.Field(i)
		// frame:"<role>" or frame:"<role>,<bits>": a Keys or Rows field may declare its packed-key width,
		// the Part field its width in partition_id.
		role, declaredBits, hasBits := strings.Cut(field.Tag.Get("frame"), ",")
		if role == "" {
			continue
		}
		kind := field.Type.Kind()
		isFloat := kind == reflect.Float32 || kind == reflect.Float64
		if !isFloat && !isIntegerKind(kind) {
			panic(fmt.Sprintf("dataframe: %v field %s must be an integer or a float, not %v", frameType, field.Name, field.Type))
		}
		bits := IntegerKindBits(kind)
		if hasBits {
			parsedBits, err := strconv.Atoi(declaredBits)
			if err != nil || parsedBits < 1 || parsedBits > MaxPackedKeyBits || role == "sum" {
				panic(fmt.Sprintf(`dataframe: %v field %s has frame:%q: a key, row or part takes "<role>,<bits>", bits 1 to %d`, frameType, field.Name, field.Tag.Get("frame"), MaxPackedKeyBits))
			}
			bits = parsedBits
		}
		// The field position names the column in the frame's shape: moving a field rebuilds the frame.
		column := Column{FieldName: field.Name, ColumnID: i + 1, IsFloat: isFloat, Bits: bits, Kind: kind}
		projected := projectedField{name: field.Name, offset: field.Offset, kind: kind}
		switch role {
		case "key":
			projection.Keys, keyFields = append(projection.Keys, column), append(keyFields, projected)
		case "row":
			projection.Rows, rowFields = append(projection.Rows, column), append(rowFields, projected)
		case "sum":
			projection.Sums, sumFields = append(projection.Sums, column), append(sumFields, projected)
		case "part":
			projection.Part, partFields = &column, append(partFields, projected)
		default:
			panic(fmt.Sprintf(`dataframe: %v field %s has frame:%q: take "key", "row", "sum" or "part"`, frameType, field.Name, role))
		}
	}
	projection.fields = slices.Concat(keyFields, rowFields, sumFields, partFields)
	// A frame with a Part may have no Keys: the Part leads its files' keys (ChangedFilesOfAggregate).
	if (len(keyFields) == 0 && len(partFields) == 0) || len(rowFields) == 0 || len(partFields) > 1 {
		panic(fmt.Sprintf(`dataframe: %v needs a frame:"key" or a frame:"part" field, a frame:"row" field, and takes at most one frame:"part"`, frameType))
	}
	return projection
}

// IntegerKindBits is the non-negative range of an integer kind in bits (an int16 holds 0..2^15-1): a
// Keys or Rows column's packed-key width when it declares none. 0 for a float.
func IntegerKindBits(kind reflect.Kind) int {
	switch kind {
	case reflect.Int8:
		return 7
	case reflect.Uint8:
		return 8
	case reflect.Int16:
		return 15
	case reflect.Uint16:
		return 16
	case reflect.Int32:
		return 31
	case reflect.Uint32:
		return 32
	case reflect.Int, reflect.Int64:
		return 63
	}
	return 0
}

func isIntegerKind(kind reflect.Kind) bool {
	switch kind {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint8, reflect.Uint16, reflect.Uint32:
		return true
	}
	return false
}

// read is the field's value in the struct at framePointer as a line keeps it (floats × FloatScale).
func (field projectedField) read(framePointer unsafe.Pointer) (int64, error) {
	pointer := unsafe.Add(framePointer, field.offset)
	switch field.kind {
	case reflect.Int:
		return int64(*(*int)(pointer)), nil
	case reflect.Int8:
		return int64(*(*int8)(pointer)), nil
	case reflect.Int16:
		return int64(*(*int16)(pointer)), nil
	case reflect.Int32:
		return int64(*(*int32)(pointer)), nil
	case reflect.Int64:
		return *(*int64)(pointer), nil
	case reflect.Uint8:
		return int64(*(*uint8)(pointer)), nil
	case reflect.Uint16:
		return int64(*(*uint16)(pointer)), nil
	case reflect.Uint32:
		return int64(*(*uint32)(pointer)), nil
	}
	floatValue := float64(*(*float32)(pointer))
	if field.kind == reflect.Float64 {
		floatValue = *(*float64)(pointer)
	}
	scaled, isKept := ScaledFloat(floatValue)
	if !isKept {
		return 0, fmt.Errorf("field %s holds %v, outside what a frame keeps (±1.1e12, 6 decimals)", field.name, floatValue)
	}
	return scaled, nil
}

// write sets the field in the struct at framePointer from a line's value, read's inverse: a float
// field takes value / FloatScale.
func (field projectedField) write(framePointer unsafe.Pointer, value int64) {
	pointer := unsafe.Add(framePointer, field.offset)
	switch field.kind {
	case reflect.Int:
		*(*int)(pointer) = int(value)
	case reflect.Int8:
		*(*int8)(pointer) = int8(value)
	case reflect.Int16:
		*(*int16)(pointer) = int16(value)
	case reflect.Int32:
		*(*int32)(pointer) = int32(value)
	case reflect.Int64:
		*(*int64)(pointer) = value
	case reflect.Uint8:
		*(*uint8)(pointer) = uint8(value)
	case reflect.Uint16:
		*(*uint16)(pointer) = uint16(value)
	case reflect.Uint32:
		*(*uint32)(pointer) = uint32(value)
	case reflect.Float32:
		*(*float32)(pointer) = float32(float64(value) / FloatScale)
	case reflect.Float64:
		*(*float64)(pointer) = float64(value) / FloatScale
	}
}
