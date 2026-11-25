package verify

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"sortferry/publish"
	"sortferry/stableorder"
)

type Lineage struct {
	Lane         string  `json:"lane"`
	Parent       int64   `json:"parent"`
	Child        int64   `json:"child"`
	RouteChanged bool    `json:"route_changed"`
	Steps        []int64 `json:"steps"`
	Added        []int64 `json:"added"`
	Removed      []int64 `json:"removed"`
	PagesReused  int     `json:"pages_reused"`
	ParentRows   int64   `json:"parent_rows"`
	ChildRows    int64   `json:"child_rows"`
}

func (a Auditor) Lineage(ctx context.Context, lane string, parent, child int64) (Lineage, error) {
	left, err := a.Store.GenerationForLane(ctx, lane, parent)
	if err != nil {
		return Lineage{}, err
	}
	right, err := a.Store.GenerationForLane(ctx, lane, child)
	if err != nil {
		return Lineage{}, err
	}
	result := Lineage{Lane: lane, Parent: left.ID, Child: right.ID, RouteChanged: left.Route != right.Route,
		Added: publish.Difference(right.Leaves, left.Leaves), Removed: publish.Difference(left.Leaves, right.Leaves)}
	visited := make(map[int64]bool)
	for current := right; ; {
		if visited[current.ID] {
			return Lineage{}, errors.New("generation ancestry contains a cycle")
		}
		visited[current.ID] = true
		result.Steps = append(result.Steps, current.ID)
		if current.ID == left.ID {
			break
		}
		if current.Parent == 0 || current.Parent >= current.ID {
			return Lineage{}, fmt.Errorf("%w: generation %d does not descend from %d",
				publish.ErrConflict, right.ID, left.ID)
		}
		current, err = a.Store.GenerationForLane(ctx, lane, current.Parent)
		if err != nil {
			return Lineage{}, err
		}
	}
	slices.Reverse(result.Steps)
	leftPages := make(map[string]int, len(left.Pages))
	for _, page := range left.Pages {
		leftPages[page.ID]++
		result.ParentRows += page.Bounds.Count
	}
	for _, page := range right.Pages {
		result.ChildRows += page.Bounds.Count
		if leftPages[page.ID] > 0 {
			result.PagesReused++
			leftPages[page.ID]--
		}
	}
	return result, nil
}

type Group struct {
	Key      string `json:"key"`
	Rows     int64  `json:"rows"`
	Positive int64  `json:"positive"`
	Negative int64  `json:"negative"`
}

type GroupReport struct {
	Generation   int64   `json:"generation"`
	Groups       []Group `json:"groups"`
	ScannedPages int     `json:"scanned_pages"`
	ScannedBytes int64   `json:"scanned_bytes"`
}

func (a Auditor) Groups(ctx context.Context, lane string, generation int64, low, high string) (GroupReport, error) {
	if low != "" && high != "" && low >= high {
		return GroupReport{}, errors.New("invalid key bounds")
	}
	gen, err := a.Store.GenerationForLane(ctx, lane, generation)
	if err != nil {
		return GroupReport{}, err
	}
	report := GroupReport{Generation: gen.ID, Groups: make([]Group, 0)}
	for _, page := range gen.Pages {
		if !page.Bounds.Intersects(low, high) {
			continue
		}
		_, bytes, err := CheckObject(ctx, a.Objects, page, func(row stableorder.Record) error {
			if !stableorder.Contains(row.Key, low, high) {
				return nil
			}
			i := len(report.Groups) - 1
			if i < 0 || report.Groups[i].Key != row.Key {
				report.Groups = append(report.Groups, Group{Key: row.Key})
				i++
			}
			group := &report.Groups[i]
			group.Rows++
			var ok bool
			if row.Quantity >= 0 {
				group.Positive, ok = checkedAdd(group.Positive, row.Quantity)
			} else {
				group.Negative, ok = checkedAdd(group.Negative, row.Quantity)
			}
			if !ok {
				return fmt.Errorf("quantity overflow at key %q", row.Key)
			}
			return nil
		})
		if err != nil {
			return GroupReport{}, err
		}
		report.ScannedPages++
		report.ScannedBytes += bytes
	}
	return report, nil
}

func checkedAdd(a, b int64) (int64, bool) {
	c := a + b
	if b > 0 && c < a || b < 0 && c > a {
		return a, false
	}
	return c, true
}
