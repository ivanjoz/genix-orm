package db

import (
	"strings"
	"testing"
)

type sharedTestFrame struct {
	Date   int16 `frame:"part,13"`
	SiteID int16 `frame:"key"`
	Kind   int8  `frame:"row,6"`
	Amount int32 `frame:"sum"`
}

type sharedTestOtherFrame struct {
	SiteID int16 `frame:"key"`
	Kind   int8  `frame:"row,6"`
	Amount int32 `frame:"sum"`
}

type sharedTestRecord struct{ Amount int32 }

func (record *sharedTestRecord) toFrames(lines []sharedTestFrame) []sharedTestFrame { return lines }

func (record *sharedTestRecord) toOtherFrames(lines []sharedTestOtherFrame) []sharedTestOtherFrame {
	return lines
}

func TestResolveShared(t *testing.T) {
	shared := DeclareSharedFrame[sharedTestFrame](SharedFrame{Name: "test-cash", Version: 2, UseWeekSpread: true, OwnerRow: "Kind"})
	member := DataFrame{Shared: shared, Version: 1, OwnedRows: []int64{1, 2}, ToFrames: ToFrames((*sharedTestRecord).toFrames)}

	resolved, err := member.ResolveShared("sales")
	if err != nil {
		t.Fatal(err)
	}
	if resolved.Name != "test-cash" || !resolved.UseWeekSpread || resolved.Version != 1 {
		t.Fatalf("a member takes the shared name and flags and keeps its Version: %+v", resolved)
	}
	if spec := resolved.SharedSpec(); spec.LayoutVersion != 2 || spec.OwnerRow != "Kind" || len(spec.OwnedValues) != 2 {
		t.Fatalf("shared spec: %+v", spec)
	}
	// Compiling the same table again claims the same values.
	if _, err := member.ResolveShared("sales"); err != nil {
		t.Fatalf("a table compiled twice: %v", err)
	}

	refusals := map[string]DataFrame{
		"owned by":           {Shared: shared, OwnedRows: []int64{2, 3}, ToFrames: ToFrames((*sharedTestRecord).toFrames)},
		"takes its name":     {Shared: shared, Name: "mine", OwnedRows: []int64{4}, ToFrames: ToFrames((*sharedTestRecord).toFrames)},
		"needs ToFrames":     {Shared: shared, OwnedRows: []int64{5}},
		"ToFrames appends":   {Shared: shared, OwnedRows: []int64{6}, ToFrames: ToFrames((*sharedTestRecord).toOtherFrames)},
		"takes its name and": {Shared: shared, UseFileCache: true, OwnedRows: []int64{7}, ToFrames: ToFrames((*sharedTestRecord).toFrames)},
	}
	for expectedMessage, refused := range refusals {
		if _, err := refused.ResolveShared("expenses"); err == nil || !strings.Contains(err.Error(), expectedMessage) {
			t.Fatalf("expected an error containing %q, got %v", expectedMessage, err)
		}
	}
}
