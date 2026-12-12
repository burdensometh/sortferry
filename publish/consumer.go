package publish

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"sortferry/stableorder"
)

// Consumer is the durable consumption boundary for one exporter on a lane.
//
// Boundary is the confirmed source position. Everything at or before it has
// been delivered and is never sent again; everything after it is still owed on
// the main stream. The boundary is fixed at the first confirmation and never
// moves, so a process restart, a repeated confirmation, and a route change all
// judge progress by exactly the same line. Base is the generation that was
// current when the boundary was confirmed, which defines the interval that late
// (already-passed) keys fall into.
type Consumer struct {
	Lane      string           `json:"lane"`
	Name      string           `json:"name"`
	Boundary  stableorder.Mark `json:"boundary"`
	Base      int64            `json:"base_generation"`
	UpdatedAt time.Time        `json:"updated_at"`
}

const consumerColumns = "lane,name,boundary_key,boundary_leaf,boundary_offset,base_generation,updated_at"

func scanConsumer(row scanner) (Consumer, error) {
	var c Consumer
	var key string
	var leaf, offset int64
	err := row.Scan(&c.Lane, &c.Name, &key, &leaf, &offset, &c.Base, &c.UpdatedAt)
	if err != nil {
		return Consumer{}, missing(err)
	}
	c.Boundary = stableorder.Mark{Key: key, Leaf: leaf, Offset: int32(offset)}
	if !c.Boundary.Valid() || c.Boundary.IsZero() {
		return Consumer{}, errors.New("stored consumer boundary is invalid")
	}
	return c, nil
}

// Confirm records the consumption boundary once. The first confirmation fixes
// the boundary and its base generation. Every later confirmation is a no-op
// that returns the same row: a restart, a repeated confirmation, or a route
// change keeps judging by the same boundary rather than moving it.
func (s *Store) Confirm(ctx context.Context, lane, name string, mark stableorder.Mark, base int64) (Consumer, bool, error) {
	if !ValidLabel(name) || !mark.Valid() || mark.IsZero() {
		return Consumer{}, false, errors.New("invalid consumer or boundary")
	}
	var result Consumer
	var created bool
	err := s.transact(ctx, func(tx pgx.Tx) error {
		current, err := findConsumer(ctx, tx, lane, name, "FOR UPDATE")
		switch {
		case err == nil:
			result = current
			return nil
		case !errors.Is(err, ErrNotFound):
			return err
		}
		if base <= 0 {
			return errors.New("first confirmation requires a base generation")
		}
		gen, err := generation(ctx, tx, base)
		if err != nil {
			return err
		}
		if gen.Lane != lane {
			return ErrNotFound
		}
		result, err = scanConsumer(tx.QueryRow(ctx, `INSERT INTO sf_consumers
		(lane,name,boundary_key,boundary_leaf,boundary_offset,base_generation)
		VALUES($1,$2,$3,$4,$5,$6)
		ON CONFLICT (lane,name) DO NOTHING
		RETURNING `+consumerColumns,
			lane, name, mark.Key, mark.Leaf, int64(mark.Offset), base))
		if errors.Is(err, ErrNotFound) {
			// A concurrent confirmation created the row first; adopt it so the
			// boundary stays single and fixed.
			result, err = findConsumer(ctx, tx, lane, name, "FOR UPDATE")
			return err
		}
		created = err == nil
		return err
	})
	return result, created, err
}

func findConsumer(ctx context.Context, db reader, lane, name, lock string) (Consumer, error) {
	return scanConsumer(db.QueryRow(ctx, "SELECT "+consumerColumns+
		" FROM sf_consumers WHERE lane=$1 AND name=$2 "+lock, lane, name))
}

func (s *Store) Consumer(ctx context.Context, lane, name string) (Consumer, error) {
	return findConsumer(ctx, s.pool, lane, name, "")
}

func (s *Store) Consumers(ctx context.Context, lane string) ([]Consumer, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+consumerColumns+
		" FROM sf_consumers WHERE lane=$1 ORDER BY name", lane)
	return collect(rows, err, scanConsumer)
}

func (c Consumer) String() string {
	return fmt.Sprintf("%s/%s@%s", c.Lane, c.Name, c.Boundary.Key)
}
