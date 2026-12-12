package stableorder

import (
	"context"
	"io"
	"slices"
	"testing"
)

type sliceStream struct {
	rows []Record
}

func (s *sliceStream) Read() (Record, error) {
	if len(s.rows) == 0 {
		return Record{}, io.EOF
	}
	row := s.rows[0]
	s.rows = s.rows[1:]
	return row, nil
}

func mergeAll(t *testing.T, sources []Stream) []Record {
	t.Helper()
	var out []Record
	err := Merge(context.Background(), sources, func(row Record) error {
		out = append(out, row)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func origins(rows []Record) []Origin {
	out := make([]Origin, len(rows))
	for i, row := range rows {
		out[i] = row.Origin
	}
	return out
}

func TestMergeOrdersEqualKeysBySealThenInputOrder(t *testing.T) {
	// Stream order disagrees with seal order: the first stream carries the
	// later-sealed batch. Equal keys must follow (leaf, offset), not streams.
	sources := []Stream{
		&sliceStream{rows: []Record{
			{Key: "k", Payload: "late-a", Origin: Origin{Leaf: 3, Offset: 0}},
			{Key: "k", Payload: "late-b", Origin: Origin{Leaf: 3, Offset: 1}},
			{Key: "z", Payload: "late-c", Origin: Origin{Leaf: 3, Offset: 2}},
		}},
		&sliceStream{rows: []Record{
			{Key: "k", Payload: "early-a", Origin: Origin{Leaf: 1, Offset: 0}},
			{Key: "k", Payload: "early-b", Origin: Origin{Leaf: 1, Offset: 1}},
		}},
		&sliceStream{rows: []Record{
			{Key: "a", Payload: "first", Origin: Origin{Leaf: 2, Offset: 0}},
			{Key: "k", Payload: "middle", Origin: Origin{Leaf: 2, Offset: 1}},
		}},
	}
	got := mergeAll(t, sources)
	want := []Origin{
		{Leaf: 2, Offset: 0},                       // a
		{Leaf: 1, Offset: 0}, {Leaf: 1, Offset: 1}, // k, earliest batch first
		{Leaf: 2, Offset: 1},
		{Leaf: 3, Offset: 0}, {Leaf: 3, Offset: 1}, // k, latest batch last
		{Leaf: 3, Offset: 2}, // z
	}
	if !slices.Equal(origins(got), want) {
		t.Fatalf("order=%v want %v", origins(got), want)
	}
	if !Sorted(got) {
		t.Fatalf("output not key sorted: %v", got)
	}
}

func TestMergeIsDeterministicForSharedOrigins(t *testing.T) {
	// Records with identical origins (a replayed batch read twice) fall back
	// to stream order so the merge stays total and deterministic.
	sources := []Stream{
		&sliceStream{rows: []Record{{Key: "k", Origin: Origin{Leaf: 4, Offset: 0}}}},
		&sliceStream{rows: []Record{{Key: "k", Origin: Origin{Leaf: 4, Offset: 0}}}},
	}
	first := mergeAll(t, sources)
	second := mergeAll(t, []Stream{
		&sliceStream{rows: []Record{{Key: "k", Origin: Origin{Leaf: 4, Offset: 0}}}},
		&sliceStream{rows: []Record{{Key: "k", Origin: Origin{Leaf: 4, Offset: 0}}}},
	})
	if len(first) != 2 || !slices.Equal(first, second) {
		t.Fatalf("non-deterministic merge: %v vs %v", first, second)
	}
}
