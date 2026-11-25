package publish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"sortferry/runwriter"
)

const buildColumns = "id,lane,route,epoch,parent,page_rows,leaves,expected_rows,phase,owner,stages,pages,error,created_at,started_at,finished_at"

func scanBuild(row scanner) (Build, error) {
	var build Build
	var stages, pages []byte
	err := row.Scan(&build.ID, &build.Lane, &build.Route, &build.Epoch, &build.Parent,
		&build.PageRows, &build.Leaves, &build.ExpectedRows, &build.Phase, &build.Owner,
		&stages, &pages, &build.Error, &build.CreatedAt, &build.StartedAt, &build.FinishedAt)
	if err != nil {
		return Build{}, missing(err)
	}
	if err := readJSON(stages, &build.Stages); err != nil {
		return Build{}, err
	}
	return build, readJSON(pages, &build.Pages)
}

func (s *Store) Build(ctx context.Context, id int64) (Build, error) {
	return getBuild(ctx, s.pool, id, "")
}

func getBuild(ctx context.Context, db reader, id int64, lock string) (Build, error) {
	return scanBuild(db.QueryRow(ctx, "SELECT "+buildColumns+" FROM sf_builds WHERE id=$1 "+lock, id))
}

func (s *Store) Builds(ctx context.Context, name string) ([]Build, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+buildColumns+" FROM sf_builds WHERE lane=$1 ORDER BY id DESC LIMIT 500", name)
	return collect(rows, err, scanBuild)
}

func (s *Store) Queue(ctx context.Context, name string) (Build, error) {
	var result Build
	err := s.transact(ctx, func(tx pgx.Tx) error {
		lane, err := findLane(ctx, tx, name, "FOR UPDATE")
		if err != nil {
			return err
		}
		var leaves []int64
		var count int64
		err = tx.QueryRow(ctx, `SELECT coalesce(array_agg(id ORDER BY id),ARRAY[]::bigint[]),
			coalesce(sum(rows),0)::bigint FROM sf_leaves WHERE lane=$1`, name).Scan(&leaves, &count)
		if err != nil {
			return err
		}
		result, err = scanBuild(tx.QueryRow(ctx, `INSERT INTO sf_builds
			(lane,route,epoch,parent,page_rows,leaves,expected_rows,phase)
			VALUES($1,$2,$3,$4,$5,$6,$7,'queued') RETURNING `+buildColumns,
			lane.Name, lane.Desired, lane.Epoch, lane.Head, lane.PageRows, leaves, count))
		return err
	})
	return result, err
}

func (s *Store) Claim(ctx context.Context, owner string, buildID int64) (Build, error) {
	if !ValidLabel(owner) {
		return Build{}, errors.New("invalid executor label")
	}
	build, err := scanBuild(s.pool.QueryRow(ctx, `UPDATE sf_builds SET phase='running',
		owner=$1,started_at=clock_timestamp(),finished_at=NULL,error=''
		WHERE id=(SELECT id FROM sf_builds WHERE phase='queued'
			AND ($2::bigint=0 OR id=$2) ORDER BY id
			FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING `+buildColumns, owner, buildID))
	if errors.Is(err, ErrNotFound) {
		return Build{}, ErrIdle
	}
	return build, err
}

func (s *Store) AddStage(ctx context.Context, id int64, owner string, stage Stage) error {
	raw, err := json.Marshal([]Stage{stage})
	if err != nil {
		return err
	}
	tag, err := s.pool.Exec(ctx, `UPDATE sf_builds SET stages=stages || $4::jsonb
		WHERE id=$1 AND phase='running' AND owner=$2 AND jsonb_array_length(stages)=$3`,
		id, owner, stage.Index, raw)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: stale stage acknowledgement", ErrConflict)
	}
	return nil
}

func (s *Store) Complete(ctx context.Context, id int64, owner string, pages []runwriter.Descriptor) (Build, error) {
	if pages == nil {
		pages = []runwriter.Descriptor{}
	}
	var count int64
	for i, page := range pages {
		if page.Bounds.Count < 1 || page.Bytes < 1 || !runwriter.ValidID(page.ID) {
			return Build{}, errors.New("invalid page receipt")
		}
		if i > 0 && pages[i-1].Bounds.Last > page.Bounds.First {
			return Build{}, errors.New("page boundary is out of order")
		}
		count += page.Bounds.Count
	}
	raw, err := json.Marshal(pages)
	if err != nil {
		return Build{}, err
	}
	build, err := scanBuild(s.pool.QueryRow(ctx, `UPDATE sf_builds SET phase='ready',pages=$3::jsonb,
		finished_at=clock_timestamp() WHERE id=$1 AND owner=$2 AND phase='running'
		AND expected_rows=$4 RETURNING `+buildColumns, id, owner, raw, count))
	if errors.Is(err, ErrNotFound) {
		return Build{}, fmt.Errorf("%w: row count or executor mismatch", ErrConflict)
	}
	return build, err
}

func (s *Store) Fail(ctx context.Context, id int64, owner string, cause error) error {
	tag, err := s.pool.Exec(ctx, `UPDATE sf_builds SET phase='failed',error=$3,
		finished_at=clock_timestamp() WHERE id=$1 AND owner=$2 AND phase='running'`,
		id, owner, cause.Error())
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrConflict
	}
	return nil
}

func (s *Store) Requeue(ctx context.Context, id int64, owner string) (Build, error) {
	if !ValidLabel(owner) {
		return Build{}, errors.New("requeue requires the previous executor label")
	}
	result, err := scanBuild(s.pool.QueryRow(ctx, `UPDATE sf_builds SET phase='queued',owner='',
		error='',stages='[]',pages='[]',started_at=NULL,finished_at=NULL
		WHERE id=$1 AND owner=$2 AND phase IN ('running','failed') RETURNING `+buildColumns, id, owner))
	if errors.Is(err, ErrNotFound) {
		return Build{}, fmt.Errorf("%w: build owner or phase changed", ErrConflict)
	}
	return result, err
}
