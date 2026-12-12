package stableorder

import "testing"

func TestMarkOrderMatchesSourceOrder(t *testing.T) {
	records := []Record{
		{Key: "a", Origin: Origin{Leaf: 1, Offset: 0}},
		{Key: "b", Origin: Origin{Leaf: 1, Offset: 1}},
		{Key: "b", Origin: Origin{Leaf: 2, Offset: 0}},
		{Key: "c", Origin: Origin{Leaf: 2, Offset: 1}},
	}
	for i := 0; i+1 < len(records); i++ {
		if SourceOrder(records[i], records[i+1]) > 0 {
			t.Fatalf("fixture is not in source order at %d", i)
		}
		if CompareMark(MarkFor(records[i]), MarkFor(records[i+1])) > 0 {
			t.Fatalf("mark order disagrees with source order at %d", i)
		}
	}
	boundary := Mark{Key: "b", Leaf: 1, Offset: 1}
	if AfterMark(records[1], boundary) {
		t.Fatal("boundary record should not sort after itself")
	}
	if !AfterMark(records[2], boundary) {
		t.Fatal("later leaf with the same key should sort after the boundary")
	}
	if !(Mark{}).IsZero() || !(Mark{}).Valid() {
		t.Fatal("zero mark should be valid and empty")
	}
	if (Mark{Key: "a", Leaf: -1}).Valid() {
		t.Fatal("negative leaf accepted")
	}
}
