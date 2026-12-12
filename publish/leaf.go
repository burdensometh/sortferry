package publish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"sortferry/runwriter"
)

const leafColumns = "id,lane,worker,request,input_hash,object_id,bytes,rows,first_key,last_key,write_io,sealed_at"

func scanLeaf(row scanner) (Leaf, error) {
	var leaf Leaf
	var raw []byte
	err := row.Scan(&leaf.ID, &leaf.Lane, &leaf.Worker, &leaf.Request, &leaf.InputHash,
		&leaf.Run.ID, &leaf.Run.Bytes, &leaf.Run.Bounds.Count, &leaf.Run.Bounds.First,
		&leaf.Run.Bounds.Last, &raw, &leaf.SealedAt)
	if err != nil {
		return Leaf{}, missing(err)
	}
	return leaf, readJSON(raw, &leaf.IO)
}

func (s *Store) Leaf(ctx context.Context, id int64) (Leaf, error) {
	return scanLeaf(s.pool.QueryRow(ctx, "SELECT "+leafColumns+" FROM sf_leaves WHERE id=$1", id))
}

func (s *Store) Leaves(ctx context.Context, name string, ids []int64) ([]Leaf, error) {
	return listLeaves(ctx, s.pool, name, ids)
}

// SealedLeaves returns every sealed leaf for a lane in ascending ID order. It
// is the logical source set a follow or late stream merges, so newly sealed
// leaves are picked up without re-pinning a physical generation.
func (s *Store) SealedLeaves(ctx context.Context, name string) ([]Leaf, error) {
	return listLeaves(ctx, s.pool, name, nil)
}

func listLeaves(ctx context.Context, db reader, name string, ids []int64) ([]Leaf, error) {
	if ids == nil {
		rows, err := db.Query(ctx, "SELECT "+leafColumns+" FROM sf_leaves WHERE lane=$1 ORDER BY id", name)
		return collect(rows, err, scanLeaf)
	}
	rows, err := db.Query(ctx, "SELECT "+leafColumns+" FROM sf_leaves WHERE lane=$1 AND id=ANY($2) ORDER BY id", name, ids)
	return collect(rows, err, scanLeaf)
}

type SealRequest struct {
	Lane      string
	Worker    string
	Request   string
	InputHash string
}

type MaterializeLeaf func(int64) (runwriter.Descriptor, runwriter.IO, error)

func (s *Store) Seal(ctx context.Context, req SealRequest, write MaterializeLeaf) (Leaf, bool, error) {
	if !ValidLabel(req.Lane) || !ValidLabel(req.Worker) || !ValidLabel(req.Request) ||
		!runwriter.ValidID(req.InputHash) {
		return Leaf{}, false, errors.New("invalid leaf request")
	}
	var leaf Leaf
	var replay bool
	err := s.transact(ctx, func(tx pgx.Tx) error {
		// The sealer serializes allocation, materialization, and receipt signing.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", sealLock); err != nil {
			return err
		}
		previous, err := scanLeaf(tx.QueryRow(ctx, "SELECT "+leafColumns+
			" FROM sf_leaves WHERE lane=$1 AND worker=$2 AND request=$3",
			req.Lane, req.Worker, req.Request))
		if err == nil {
			if previous.InputHash != req.InputHash {
				return fmt.Errorf("%w: request content changed", ErrConflict)
			}
			leaf, replay = previous, true
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		if _, err := findLane(ctx, tx, req.Lane, ""); err != nil {
			return err
		}
		var id int64
		if err := tx.QueryRow(ctx, "SELECT nextval('sf_leaf_id')").Scan(&id); err != nil {
			return err
		}
		desc, stats, err := write(id)
		if err != nil {
			return err
		}
		if !runwriter.ValidID(desc.ID) || desc.Bytes <= 0 || desc.Bounds.Count <= 0 {
			return errors.New("invalid materialized leaf")
		}
		raw, err := json.Marshal(stats)
		if err != nil {
			return err
		}
		row := tx.QueryRow(ctx, `INSERT INTO sf_leaves
			(id,lane,worker,request,input_hash,object_id,bytes,rows,first_key,last_key,write_io)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING `+leafColumns,
			id, req.Lane, req.Worker, req.Request, req.InputHash, desc.ID, desc.Bytes,
			desc.Bounds.Count, desc.Bounds.First, desc.Bounds.Last, raw)
		leaf, err = scanLeaf(row)
		return err
	})
	return leaf, replay, err
}
