package publish

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const generationColumns = "id,build_id,lane,route,epoch,parent,leaves,expected_rows,pages,created_at"

func scanGeneration(row scanner) (Generation, error) {
	var g Generation
	var raw []byte
	err := row.Scan(&g.ID, &g.Build, &g.Lane, &g.Route, &g.Epoch, &g.Parent,
		&g.Leaves, &g.ExpectedRows, &raw, &g.CreatedAt)
	if err != nil {
		return Generation{}, missing(err)
	}
	return g, readJSON(raw, &g.Pages)
}

func generation(ctx context.Context, db reader, id int64) (Generation, error) {
	return scanGeneration(db.QueryRow(ctx, "SELECT "+generationColumns+" FROM sf_generations WHERE id=$1", id))
}

func (s *Store) Generation(ctx context.Context, id int64) (Generation, error) {
	return generation(ctx, s.pool, id)
}

func (s *Store) Generations(ctx context.Context, lane string) ([]Generation, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+generationColumns+" FROM sf_generations WHERE lane=$1 ORDER BY id DESC LIMIT 500", lane)
	return collect(rows, err, scanGeneration)
}

func (s *Store) Publish(ctx context.Context, id int64) (Generation, error) {
	var gen Generation
	stale := false
	err := s.transact(ctx, func(tx pgx.Tx) error {
		build, err := getBuild(ctx, tx, id, "FOR UPDATE")
		if err != nil {
			return err
		}
		if build.Phase == Published {
			gen, err = scanGeneration(tx.QueryRow(ctx, "SELECT "+generationColumns+" FROM sf_generations WHERE build_id=$1", id))
			return err
		}
		if build.Phase != Ready {
			return fmt.Errorf("%w: build phase is %s", ErrConflict, build.Phase)
		}
		lane, err := findLane(ctx, tx, build.Lane, "FOR UPDATE")
		if err != nil {
			return err
		}
		if lane.Head != build.Parent || lane.Epoch != build.Epoch || lane.Desired != build.Route {
			stale = true
			_, err := tx.Exec(ctx, "UPDATE sf_builds SET phase='superseded',error='parent or route changed' WHERE id=$1", id)
			return err
		}
		gen, err = scanGeneration(tx.QueryRow(ctx, `INSERT INTO sf_generations
			(build_id,lane,route,epoch,parent,leaves,expected_rows,pages)
			SELECT id,lane,route,epoch,parent,leaves,expected_rows,pages FROM sf_builds
			WHERE id=$1 RETURNING `+generationColumns, id))
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE sf_lanes SET head=$2,route=$3 WHERE name=$1",
			gen.Lane, gen.ID, gen.Route); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE sf_builds SET phase='published' WHERE id=$1", id)
		return err
	})
	if stale && err == nil {
		err = fmt.Errorf("%w: parent or route changed", ErrConflict)
	}
	return gen, err
}

func (s *Store) Current(ctx context.Context, name string) (Generation, error) {
	return scanGeneration(s.pool.QueryRow(ctx, `SELECT g.id,g.build_id,g.lane,g.route,g.epoch,
		g.parent,g.leaves,g.expected_rows,g.pages,g.created_at FROM sf_lanes l
		JOIN sf_generations g ON l.head=g.id WHERE l.name=$1`, name))
}

func (s *Store) GenerationForLane(ctx context.Context, lane string, id int64) (Generation, error) {
	if id == 0 {
		return s.Current(ctx, lane)
	}
	g, err := s.Generation(ctx, id)
	if err != nil {
		return Generation{}, err
	}
	if g.Lane != lane {
		return Generation{}, ErrNotFound
	}
	return g, nil
}

func (s *Store) CheckSelection(ctx context.Context, lane string, id int64) error {
	_, err := s.GenerationForLane(ctx, lane, id)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: no generation for %s", err, lane)
	}
	return err
}
