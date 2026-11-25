package verify

import (
	"context"
	"errors"
	"slices"
	"time"

	"sortferry/publish"
	"sortferry/runwriter"
)

type Collection struct {
	Scanned       int                      `json:"scanned"`
	Referenced    int                      `json:"referenced"`
	Eligible      []runwriter.StoredObject `json:"eligible"`
	RetainedYoung int                      `json:"retained_young"`
	Deleted       []string                 `json:"deleted"`
	Missing       []publish.Reference      `json:"missing"`
}

func (a Auditor) Collect(ctx context.Context, age time.Duration, apply bool) (Collection, error) {
	if age < 0 {
		return Collection{}, errors.New("object age must be nonnegative")
	}
	result := Collection{
		Eligible: make([]runwriter.StoredObject, 0),
		Deleted:  make([]string, 0),
		Missing:  make([]publish.Reference, 0),
	}
	err := a.Store.WhileCollecting(ctx, func(guard publish.Guard) error {
		refs, err := a.Store.References(ctx, guard)
		if err != nil {
			return err
		}
		objects, err := a.Objects.Inventory(ctx)
		if err != nil {
			return err
		}
		live := make(map[string]struct{}, len(refs))
		for _, ref := range refs {
			live[ref.Object] = struct{}{}
		}
		result.Referenced = len(live)
		result.Scanned = len(objects)
		candidate := time.Now().Add(-age)
		present := make(map[string]bool, len(objects))
		for _, object := range objects {
			present[object.ID] = true
			if _, ok := live[object.ID]; ok {
				continue
			}
			if object.Modified.After(candidate) {
				result.RetainedYoung++
				continue
			}
			result.Eligible = append(result.Eligible, object)
		}
		for _, ref := range refs {
			if !present[ref.Object] {
				result.Missing = append(result.Missing, ref)
			}
		}
		if !apply {
			return nil
		}
		for _, object := range result.Eligible {
			if err := a.Objects.Delete(ctx, object.ID); err != nil && !errors.Is(err, runwriter.ErrMissing) {
				return err
			}
			result.Deleted = append(result.Deleted, object.ID)
		}
		slices.Sort(result.Deleted)
		return nil
	})
	return result, err
}
