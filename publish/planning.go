package publish

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func (s *Store) PlanningSnapshot(ctx context.Context, lane string, id int64) (Build, []Leaf, error) {
	var build Build
	var leaves []Leaf
	err := s.transactOptions(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var err error
		if id > 0 {
			build, err = getBuild(ctx, tx, id, "")
			if err != nil {
				return err
			}
			if build.Lane != lane {
				return ErrNotFound
			}
			leaves, err = listLeaves(ctx, tx, lane, build.Leaves)
			return err
		}
		info, err := findLane(ctx, tx, lane, "")
		if err != nil {
			return err
		}
		leaves, err = listLeaves(ctx, tx, lane, nil)
		if err != nil {
			return err
		}
		build = Build{
			Lane: lane, Parent: info.Head, Epoch: info.Epoch, Route: info.Desired, PageRows: info.PageRows,
			Leaves: make([]int64, len(leaves)),
		}
		for i, leaf := range leaves {
			build.Leaves[i] = leaf.ID
			build.ExpectedRows += leaf.Run.Bounds.Count
		}
		return nil
	})
	return build, leaves, err
}
