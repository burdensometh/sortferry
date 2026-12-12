package verify

import (
	"context"
	"errors"
	"io"
	"testing"

	"sortferry/stableorder"
)

type sliceStream struct {
	rows []stableorder.Record
}

func (s *sliceStream) next(context.Context) (stableorder.Record, error) {
	if len(s.rows) == 0 {
		return stableorder.Record{}, io.EOF
	}
	row := s.rows[0]
	s.rows = s.rows[1:]
	return row, nil
}

func records(key string, leaves ...int64) []stableorder.Record {
	rows := make([]stableorder.Record, len(leaves))
	for i, leaf := range leaves {
		rows[i] = stableorder.Record{Key: key, Origin: stableorder.Origin{Leaf: leaf}}
	}
	return rows
}

func TestMemberOrderMatching(t *testing.T) {
	left := &sliceStream{rows: append(records("k", 1, 1, 2, 3), records("m", 2, 4)...)}
	right := &sliceStream{rows: append(records("k", 1, 1, 2, 3), records("m", 2, 4)...)}
	outcome, err := diffMemberOrder(context.Background(), left, right)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.members != 6 || outcome.groups != 2 || outcome.differing != 0 || outcome.first != nil {
		t.Fatalf("unexpected outcome: %+v", outcome)
	}
}

func TestMemberOrderEmpty(t *testing.T) {
	outcome, err := diffMemberOrder(context.Background(), &sliceStream{}, &sliceStream{})
	if err != nil {
		t.Fatal(err)
	}
	if outcome.members != 0 || outcome.first != nil {
		t.Fatalf("unexpected outcome: %+v", outcome)
	}
}

func TestMemberOrderFindsFirstEqualKeyDifference(t *testing.T) {
	// The candidate swapped the equal-key records of batches 2 and 3.
	left := &sliceStream{rows: append(append(records("a", 1), records("k", 1, 2, 3)...), records("z", 4)...)}
	right := &sliceStream{rows: append(append(records("a", 1), records("k", 1, 3, 2)...), records("z", 4)...)}
	outcome, err := diffMemberOrder(context.Background(), left, right)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.members != 5 || outcome.groups != 3 || outcome.differing != 1 {
		t.Fatalf("unexpected outcome: %+v", outcome)
	}
	if outcome.first == nil {
		t.Fatal("missing first difference")
	}
	first := outcome.first
	if first.key != "k" || first.position != 2 {
		t.Fatalf("first difference at %q position %d", first.key, first.position)
	}
	if first.existing.Origin.Leaf != 2 || first.candidate.Origin.Leaf != 3 {
		t.Fatalf("conflicting records: %+v vs %+v", first.existing, first.candidate)
	}
}

func TestMemberOrderRejectsMembershipMismatch(t *testing.T) {
	left := &sliceStream{rows: records("k", 1, 2)}
	right := &sliceStream{rows: records("k", 1)}
	if _, err := diffMemberOrder(context.Background(), left, right); !errors.Is(err, errMembership) {
		t.Fatalf("expected membership error, got %v", err)
	}
	left = &sliceStream{rows: records("k", 1)}
	right = &sliceStream{rows: records("m", 1)}
	if _, err := diffMemberOrder(context.Background(), left, right); !errors.Is(err, errMembership) {
		t.Fatalf("expected membership error, got %v", err)
	}
}

func TestCommonLeaves(t *testing.T) {
	common, keep := commonLeaves([]int64{1, 2, 3, 5}, []int64{2, 3, 4, 5})
	if len(common) != 3 || common[0] != 2 || common[1] != 3 || common[2] != 5 {
		t.Fatalf("common=%v", common)
	}
	if keep[1] || !keep[2] || len(keep) != 3 {
		t.Fatalf("keep=%v", keep)
	}
}
