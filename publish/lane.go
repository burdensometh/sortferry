package publish

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const laneColumns = "name,route,desired,epoch,head,page_rows,created_at"

func scanLane(row scanner) (Lane, error) {
	var lane Lane
	err := row.Scan(&lane.Name, &lane.Route, &lane.Desired, &lane.Epoch,
		&lane.Head, &lane.PageRows, &lane.CreatedAt)
	return lane, missing(err)
}

func (s *Store) CreateLane(ctx context.Context, name string, pageRows int) (Lane, error) {
	if !ValidLabel(name) || pageRows < 1 || pageRows > 2048 {
		return Lane{}, errors.New("invalid lane or page size")
	}
	row := s.pool.QueryRow(ctx, `INSERT INTO sf_lanes(name,route,desired,page_rows)
		VALUES($1,'legacy','legacy',$2) ON CONFLICT(name) DO NOTHING RETURNING `+laneColumns, name, pageRows)
	lane, err := scanLane(row)
	if !errors.Is(err, ErrNotFound) {
		return lane, err
	}
	lane, err = s.Lane(ctx, name)
	if err == nil && lane.PageRows != pageRows {
		return Lane{}, fmt.Errorf("%w: lane already has page size %d", ErrConflict, lane.PageRows)
	}
	return lane, err
}

func (s *Store) Lane(ctx context.Context, name string) (Lane, error) {
	return findLane(ctx, s.pool, name, "")
}

func findLane(ctx context.Context, db reader, name, lock string) (Lane, error) {
	return scanLane(db.QueryRow(ctx, "SELECT "+laneColumns+" FROM sf_lanes WHERE name=$1 "+lock, name))
}

func (s *Store) Lanes(ctx context.Context) ([]Lane, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+laneColumns+" FROM sf_lanes ORDER BY name")
	return collect(rows, err, scanLane)
}

func (s *Store) SetRoute(ctx context.Context, name string, desired Route) (Lane, error) {
	if !desired.Valid() {
		return Lane{}, errors.New("invalid route")
	}
	return scanLane(s.pool.QueryRow(ctx, `UPDATE sf_lanes SET desired=$2,
		epoch=epoch + CASE WHEN desired<>$2 THEN 1 ELSE 0 END
		WHERE name=$1 RETURNING `+laneColumns, name, string(desired)))
}

func (s *Store) Status(ctx context.Context, name string) (LaneStatus, error) {
	var out LaneStatus
	err := s.transactOptions(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		lane, err := findLane(ctx, tx, name, "")
		if err != nil {
			return err
		}
		leaves, err := listLeaves(ctx, tx, name, nil)
		if err != nil {
			return err
		}
		out.Lane = lane
		all := make([]int64, len(leaves))
		for i, leaf := range leaves {
			all[i] = leaf.ID
			out.SealedRows += leaf.Run.Bounds.Count
			out.SealedHigh = leaf.ID
		}
		out.SealedLeaves = int64(len(leaves))
		var covered []int64
		if lane.Head != 0 {
			gen, err := generation(ctx, tx, lane.Head)
			if err != nil {
				return err
			}
			covered = gen.Leaves
			out.PublishedLeaves = len(covered)
			for _, page := range gen.Pages {
				out.PublishedRows += page.Bounds.Count
			}
		}
		out.Unpublished = Difference(all, covered)
		return nil
	})
	return out, err
}
