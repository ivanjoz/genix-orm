package dataframe

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"testing"
	"unsafe"
)

// derivedSourceFrame is a stored frame with two Rows and a float sum; derivedQuantityFrame derives from
// it keeping its Part and Keys, dropping the Status row and the amount, the quantity in whole units.
type derivedSourceFrame struct {
	Date      int16   `frame:"part,13"`
	SiteID    int16   `frame:"key"`
	ProductID int32   `frame:"row,20"`
	Status    int8    `frame:"row"`
	Quantity  float64 `frame:"sum"`
	Amount    int32   `frame:"sum"`
}

type derivedQuantityFrame struct {
	Date      int16 `frame:"part,13"`
	SiteID    int16 `frame:"key"`
	ProductID int32 `frame:"row,20"`
	Quantity  int32 `frame:"sum"`
}

func (record *partTestRecord) toDerivedSourceFrames(lines []derivedSourceFrame) []derivedSourceFrame {
	return append(lines, derivedSourceFrame{Date: record.Date, SiteID: record.SiteID, ProductID: record.ProductID,
		Status: record.Status, Quantity: float64(record.Units) / 4, Amount: record.Units * 10})
}

// deriveQuantity writes over the Part and Keys on purpose: they must stay the source's.
func deriveQuantity(source *derivedSourceFrame, derived *derivedQuantityFrame) bool {
	derived.Date, derived.SiteID = 0, 99
	derived.ProductID = source.ProductID
	derived.Quantity = int32(math.Round(source.Quantity))
	return derived.Quantity != 0
}

// TestDerivedFrame: a derived frame reads its source's marks and aggregate rows, sums the source rows
// that land on one derived row (the dropped Status), leaves out the rows Derive drops, keeps the source's
// Part and Keys, and has a generation of its own.
func TestDerivedFrame(t *testing.T) {
	table, err := Compile("part_test", 9, []Spec{
		{Name: "quantity", DerivedFrom: "source", UseFileCache: true, Derivation: DerivationOf(deriveQuantity)},
		{Name: "source", UseWeekSpread: true, Projection: ProjectionOf((*partTestRecord).toDerivedSourceFrames)},
	})
	if err != nil {
		t.Fatal(err)
	}
	source, derived := &table.Frames[0], table.FrameNamed("quantity")
	if derived == nil || derived.Source != source || !derived.UsesWeekSpread || derived.AggregateShape() == source.AggregateShape() {
		t.Fatalf("derived frame %+v", derived)
	}

	deltas := map[int64]map[int64][]int64{}
	for _, record := range []partTestRecord{
		// Each source row is derived on its own, then summed: 1.5 and 1.5 round to 2 + 2 = 4, not 3.
		{Date: 20773, SiteID: 1, ProductID: 5, Status: 1, Units: 6},
		{Date: 20773, SiteID: 1, ProductID: 5, Status: 2, Units: 6},
		{Date: 20773, SiteID: 1, ProductID: 9, Status: 1, Units: 1}, // 0.25 units: dropped by Derive
		{Date: 20775, SiteID: 2, ProductID: 9, Status: 1, Units: 10},
	} {
		lines, _ := source.linesOf(unsafe.Pointer(&record))
		if err := source.AddLines(deltas, 7, lines, 1); err != nil {
			t.Fatal(err)
		}
	}
	marks := source.TouchedFiles(deltas)
	for position := range marks {
		marks[position].Updated = 100
	}
	var table7 []AggregateRow
	for partition, partitionDeltas := range deltas {
		for _, delta := range SortedDeltas(partitionDeltas) {
			table7 = append(table7, AggregateRow{Partition: partition, PackedKey: delta.PackedKey, Sums: delta.Sums})
		}
	}
	slices.SortFunc(table7, func(left, right AggregateRow) int {
		return cmp.Or(cmp.Compare(left.Partition, right.Partition), cmp.Compare(left.PackedKey, right.PackedKey))
	})

	selection := Selection{FromKey: 1, ToKey: 2, FromPart: 20770, ToPart: 20785}
	plan := derived.PlanChangedFiles(marks, selection, "", nil)
	scanned := scanRanges(table7, source.AggregateRangesOf(7, plan.Send))
	answer, builtContents, err := derived.ChangedFilesOfPlan(plan, scanned, nil, selection, 1_000)
	if err != nil {
		t.Fatal(err)
	}
	if answer.Generation != derived.AggregateShape() || answer.RowColumnCount != 1 || answer.SumsCount != 1 || len(builtContents) != 2 {
		t.Fatalf("answer %+v, %d built", answer, len(builtContents))
	}
	type derivedRow struct{ day, site, productID, quantity int64 }
	var got []derivedRow
	for _, changed := range answer.Files {
		file, err := DecodeFile(changed.Content, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		for position := range file.Rows[0] {
			got = append(got, derivedRow{changed.Keys[0], changed.Keys[1], file.Rows[0][position], file.Sums[0][position]})
		}
	}
	expected := []derivedRow{{20773, 1, 5, 4}, {20775, 2, 9, 3}}
	if !slices.Equal(got, expected) {
		t.Fatalf("derived rows %v, expected %v", got, expected)
	}
}

func TestDerivedFrameDeclarationErrors(t *testing.T) {
	sourceSpec := Spec{Name: "source", UseWeekSpread: true, Projection: ProjectionOf((*partTestRecord).toDerivedSourceFrames)}
	for _, test := range []struct {
		spec    Spec
		message string
	}{
		{Spec{Name: "a", DerivedFrom: "missing", Derivation: DerivationOf(deriveQuantity)}, "must be a stored frame"},
		{Spec{Name: "b", DerivedFrom: "source"}, "needs DerivedFrom and its Derivation"},
		{Spec{Name: "c", DerivedFrom: "source", Count: true, Derivation: DerivationOf(deriveQuantity)}, "takes its columns"},
		{Spec{Name: "d", DerivedFrom: "source", Derivation: DerivationOf(func(source *partTestFrame, derived *derivedQuantityFrame) bool { return true })}, "derives rows of"},
	} {
		_, err := Compile("part_test", 9, []Spec{sourceSpec, test.spec})
		if err == nil || !strings.Contains(err.Error(), test.message) {
			t.Fatalf("frame %q: got %v, expected an error with %q", test.spec.Name, err, test.message)
		}
	}
}
