package publish

import (
	"context"
	"errors"
	"time"
)

type EventKind string

const (
	LaneOpened          EventKind = "lane-opened"
	LeafSealed          EventKind = "leaf-sealed"
	BuildQueued         EventKind = "build-queued"
	BuildStarted        EventKind = "build-started"
	BuildFinished       EventKind = "build-finished"
	GenerationPublished EventKind = "generation-published"
)

var eventKinds = map[EventKind]bool{
	LaneOpened: true, LeafSealed: true, BuildQueued: true,
	BuildStarted: true, BuildFinished: true, GenerationPublished: true,
}

type EventQuery struct {
	Before     time.Time
	BeforeKind EventKind
	BeforeID   int64
	Limit      int
	Kind       EventKind
}

type Event struct {
	Kind   EventKind `json:"kind"`
	ID     int64     `json:"id"`
	Time   time.Time `json:"time"`
	Actor  string    `json:"actor,omitempty"`
	Detail string    `json:"detail,omitempty"`
}

type EventFeed struct {
	Lane  string  `json:"lane"`
	Items []Event `json:"items"`
	Next  *Event  `json:"next,omitempty"`
}

func (q EventQuery) validate() error {
	if q.Limit < 1 || q.Limit > 200 {
		return errors.New("timeline limit must be between 1 and 200")
	}
	if q.Kind != "" && !eventKinds[q.Kind] {
		return errors.New("unknown timeline event filter")
	}
	if q.Before.IsZero() && (q.BeforeKind != "" || q.BeforeID != 0) {
		return errors.New("timeline cursor requires a timestamp")
	}
	if !q.Before.IsZero() && (!eventKinds[q.BeforeKind] || q.BeforeID < 0) {
		return errors.New("timeline cursor requires a valid event kind and id")
	}
	return nil
}

const feedQuery = `WITH facts AS (
	SELECT 'lane-opened' AS kind, 0::bigint AS id, created_at AS at,
		''::text AS actor, name AS detail FROM sf_lanes WHERE name=$1
	UNION ALL
	SELECT 'leaf-sealed',id,sealed_at,worker,request FROM sf_leaves WHERE lane=$1
	UNION ALL
	SELECT 'build-queued',id,created_at,'',route FROM sf_builds WHERE lane=$1
	UNION ALL
	SELECT 'build-started',id,started_at,owner,route FROM sf_builds
		WHERE lane=$1 AND started_at IS NOT NULL
	UNION ALL
	SELECT 'build-finished',id,finished_at,owner,phase FROM sf_builds
		WHERE lane=$1 AND finished_at IS NOT NULL
	UNION ALL
	SELECT 'generation-published',id,created_at,route,build_id::text FROM sf_generations WHERE lane=$1
)
SELECT kind,id,at,actor,detail FROM facts
WHERE ($2::text='' OR kind=$2)
AND ($3::timestamptz IS NULL OR (at,kind,id)<($3,$4::text,$5::bigint))
ORDER BY at DESC,kind DESC,id DESC LIMIT $6`

func (s *Store) Timeline(ctx context.Context, lane string, q EventQuery) (EventFeed, error) {
	if err := q.validate(); err != nil {
		return EventFeed{}, err
	}
	if _, err := s.Lane(ctx, lane); err != nil {
		return EventFeed{}, err
	}
	var stamp *time.Time
	if !q.Before.IsZero() {
		stamp = &q.Before
	}
	rows, err := s.pool.Query(ctx, feedQuery, lane, q.Kind, stamp, q.BeforeKind, q.BeforeID, q.Limit+1)
	events, err := collect(rows, err, scanEvent)
	if err != nil {
		return EventFeed{}, err
	}
	return eventLimit(lane, events, q.Limit), nil
}

func scanEvent(row scanner) (Event, error) {
	var event Event
	err := row.Scan(&event.Kind, &event.ID, &event.Time, &event.Actor, &event.Detail)
	return event, err
}

func eventLimit(lane string, events []Event, limit int) EventFeed {
	result := EventFeed{Lane: lane, Items: events}
	if len(events) > limit {
		result.Items = events[:limit]
		cursor := result.Items[limit-1]
		result.Next = &Event{ID: cursor.ID, Time: cursor.Time, Kind: cursor.Kind}
	}
	return result
}
