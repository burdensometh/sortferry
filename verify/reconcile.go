package verify

import (
	"context"
	"errors"
	"sort"

	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/stableorder"
)

type ReceiptCheck struct {
	Leaf          int64  `json:"leaf"`
	Object        string `json:"object"`
	ExpectedRows  int64  `json:"expected_rows"`
	ObservedRows  int64  `json:"observed_rows"`
	ObservedBytes int64  `json:"observed_bytes"`
	Error         string `json:"error,omitempty"`
}

type Reconciliation struct {
	Lane        string         `json:"lane"`
	Generation  int64          `json:"generation"`
	Checks      []ReceiptCheck `json:"checks"`
	Omitted     []int64        `json:"omitted"`
	ExpectedNet int64          `json:"expected_net"`
	ExportNet   int64          `json:"export_net"`
}

func (a Auditor) Reconcile(ctx context.Context, lane string, id int64) (Reconciliation, error) {
	gen, err := a.Store.GenerationForLane(ctx, lane, id)
	if err != nil {
		return Reconciliation{}, err
	}
	leaves, err := a.Store.Leaves(ctx, lane, gen.Leaves)
	if err != nil {
		return Reconciliation{}, err
	}
	out := Reconciliation{Lane: lane, Generation: gen.ID, Checks: make([]ReceiptCheck, 0, len(leaves))}
	observed := make([]int64, 0, len(leaves))
	for _, leaf := range leaves {
		observed = append(observed, leaf.ID)
		rows, n, err := CheckObject(ctx, a.Objects, leaf.Run, func(row stableorder.Record) error {
			if row.Origin.Leaf != leaf.ID {
				return errors.New("leaf contains foreign record")
			}
			out.ExpectedNet += row.Quantity
			return nil
		})
		check := ReceiptCheck{Leaf: leaf.ID, Object: leaf.Run.ID, ExpectedRows: leaf.Run.Bounds.Count,
			ObservedRows: rows.Count, ObservedBytes: n}
		if err != nil {
			check.Error = err.Error()
		}
		out.Checks = append(out.Checks, check)
	}
	out.Omitted = publish.Difference(gen.Leaves, observed)
	for _, page := range gen.Pages {
		_, _, err := CheckObject(ctx, a.Objects, page, func(row stableorder.Record) error {
			out.ExportNet += row.Quantity
			return nil
		})
		if err != nil && !errors.Is(err, runwriter.ErrMissing) {
			return out, err
		}
	}
	return out, nil
}

type ObjectUse struct {
	Object string `json:"object"`
	Kind   string `json:"kind"`
	Index  int    `json:"index"`
	Bytes  int64  `json:"bytes"`
}

func Uses(build publish.Build, object string) []ObjectUse {
	uses := make([]ObjectUse, 0)
	add := func(kind string, index int, obj runwriter.Descriptor) {
		if object == "" || object == obj.ID {
			uses = append(uses, ObjectUse{Object: obj.ID, Kind: kind, Index: index, Bytes: obj.Bytes})
		}
	}
	for i, stage := range build.Stages {
		add(stage.Name, i, stage.Output)
	}
	for i, page := range build.Pages {
		add("output-page", i, page)
	}
	sort.SliceStable(uses, func(i, j int) bool { return uses[i].Object < uses[j].Object })
	return uses
}
