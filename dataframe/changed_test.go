package dataframe

import (
	"context"
	"reflect"
	"testing"

	"github.com/ivanjoz/genix-orm/utils"
)

// TestVersionsAllocateRoundRobinAndOnlyRaise: new files take the slots in turn and wrap past the
// cycle; a raise never lowers a slot; a raise that changes nothing writes nothing.
func TestVersionsAllocateRoundRobinAndOnlyRaise(t *testing.T) {
	defer func() { slotCycle = slotCount }()
	slotCycle = 3
	store := utils.NewMemoryFileStore()
	ctx := context.Background()
	versionsKey := compileTestTable(t).versionsKeyOf(7)
	slots, err := allocateAndRaiseSlots(ctx, store, versionsKey, 4, nil, 100)
	if err != nil || !reflect.DeepEqual(slots, []uint8{1, 2, 3, 1}) {
		t.Fatalf("first allocation: %v, %v", slots, err)
	}
	if slots, _ = allocateAndRaiseSlots(ctx, store, versionsKey, 1, []uint8{3}, 90); !reflect.DeepEqual(slots, []uint8{2}) {
		t.Fatalf("second allocation: %v", slots)
	}
	versions, etag, _ := readVersions(store, versionsKey)
	if versions.Counter != 5 || versions.SlotTime(1) != 100 || versions.SlotTime(2) != 100 || versions.SlotTime(3) != 100 {
		t.Fatalf("a raise to 90 must not lower slots at 100: %+v", versions.SlotTimes[:3])
	}
	if _, err := allocateAndRaiseSlots(ctx, store, versionsKey, 0, []uint8{1, 2}, 100); err != nil {
		t.Fatal(err)
	}
	if _, etagAfter, _ := readVersions(store, versionsKey); etagAfter != etag {
		t.Fatal("a raise that changes nothing must not write the versions file")
	}
	if versions.SlotTime(0) <= 1<<40 {
		t.Fatal("slot 0 (no slot yet) must never read as unchanged")
	}
	if _, err := allocateAndRaiseSlots(ctx, store, versionsKey, 0, []uint8{2}, 120); err != nil {
		t.Fatal(err)
	}
	if versions, _, _ = readVersions(store, versionsKey); versions.SlotTime(2) != 120 || versions.SlotTime(1) != 100 {
		t.Fatalf("raise of slot 2: %+v", versions.SlotTimes[:3])
	}
}

// TestHeldFilesText: the held files read back what was written; a copy without a slot (a table frame's,
// or an S3 frame's on slot 0) is written without one.
func TestHeldFilesText(t *testing.T) {
	held := []HeldFile{{Keys: []int64{2601}, Snapshot: 396172200, Slot: 7}, {Keys: []int64{2602, 4, 1}, Snapshot: 5}}
	text := FormatHeldFiles(held)
	if text != "2601.396172200.7,2602_4_1.5" {
		t.Fatalf("held files text %q", text)
	}
	if parsed, err := ParseHeldFiles(text); err != nil || !reflect.DeepEqual(parsed, held) {
		t.Fatalf("parsed %+v, err %v", parsed, err)
	}
	for _, bad := range []string{"2601", "2601.x.1", "2601.5.256", "2601.5.0", "2601.5.1.2", "-1.5.1", "a_b.5.1"} {
		if _, err := ParseHeldFiles(bad); err == nil {
			t.Fatalf("held files %q parsed", bad)
		}
	}
}
