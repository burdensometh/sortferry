package cursor

import (
	"testing"

	"sortferry/stableorder"
)

func record(key string, leaf int64, offset int32) stableorder.Record {
	return stableorder.Record{Key: key, Origin: stableorder.Origin{Leaf: leaf, Offset: offset}}
}

func TestBelongsSplitsMainAndLate(t *testing.T) {
	// The exporter confirmed after "c": boundary mark is c/leaf1/offset1 and the
	// delivered interval covers keys up to "c".
	boundary := stableorder.Mark{Key: "c", Leaf: 1, Offset: 1}

	cases := []struct {
		name string
		row  stableorder.Record
		main bool
		late bool
	}{
		{"delivered prefix", record("a", 1, 0), false, false},
		{"delivered boundary", record("c", 1, 1), false, false},
		{"remaining old record", record("d", 2, 0), true, false},
		{"new tail record", record("h2", 9, 0), true, false},
		{"late inside interval", record("bb", 9, 0), false, true},
		{"late before interval start", record("a1", 9, 0), false, true},
		{"new leaf record at boundary key", record("c", 9, 0), true, false},
	}
	baseLeaf := map[int64]bool{1: true, 2: true}
	for _, c := range cases {
		inBase := baseLeaf[c.row.Origin.Leaf]
		mark := stableorder.MarkFor(c.row)
		gotMain := belongs(c.row, mark, inBase, boundary, ModeFollow)
		gotLate := belongs(c.row, mark, inBase, boundary, ModeLate)
		if gotMain != c.main || gotLate != c.late {
			t.Fatalf("%s: main=%v want %v, late=%v want %v", c.name, gotMain, c.main, gotLate, c.late)
		}
		if gotMain && gotLate {
			t.Fatalf("%s: record on both streams", c.name)
		}
	}
}

func TestKeyMarkConsumesWholeKey(t *testing.T) {
	boundary := stableorder.KeyMark("b")
	// A base record at key "b" from any leaf/offset is already consumed.
	if belongs(record("b", 5, 3), stableorder.MarkFor(record("b", 5, 3)), true, boundary, ModeFollow) {
		t.Fatal("whole key b should be consumed by KeyMark")
	}
	// A later key is still owed.
	if !belongs(record("c", 5, 0), stableorder.MarkFor(record("c", 5, 0)), true, boundary, ModeFollow) {
		t.Fatal("key c should still be owed")
	}
}
