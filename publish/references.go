package publish

import (
	"context"
	"errors"
)

type Reference struct {
	Object string `json:"object"`
	Kind   string `json:"kind"`
	Owner  int64  `json:"owner"`
	Lane   string `json:"lane"`
}

func scanReference(row scanner) (Reference, error) {
	var ref Reference
	err := row.Scan(&ref.Object, &ref.Kind, &ref.Owner, &ref.Lane)
	return ref, err
}

func (s *Store) References(ctx context.Context, guard Guard) ([]Reference, error) {
	if !guard.lock {
		return nil, errors.New("inventory requires collection guard")
	}
	rows, err := s.pool.Query(ctx, `SELECT object_id, 'leaf', id, lane FROM sf_leaves
		UNION ALL
		SELECT p->>'id', 'current-page', g.id, g.lane FROM sf_lanes l
			JOIN sf_generations g ON l.head=g.id, LATERAL jsonb_array_elements(g.pages) AS p
		UNION ALL
		SELECT p->>'id', 'eligible-page', b.id, b.lane FROM sf_builds b,
			LATERAL jsonb_array_elements(b.pages) AS p WHERE b.phase='ready'
		UNION ALL
		SELECT p->'output'->>'id', 'working-stage', b.id, b.lane FROM sf_builds b,
			LATERAL jsonb_array_elements(b.stages) AS p WHERE b.phase IN ('running','ready')
		ORDER BY 1,2,3`)
	return collect(rows, err, scanReference)
}
