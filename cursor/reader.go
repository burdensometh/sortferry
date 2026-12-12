package cursor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/stableorder"
)

const (
	DefaultLimit = 50
	MaxLimit     = 2048
	DefaultTTL   = 10 * time.Minute
)

var errBatchFull = errors.New("cursor batch is full")

type Reader struct {
	Store   *publish.Store
	Objects runwriter.Objects
	Codec   Codec
}

type Query struct {
	Generation int64  `json:"generation,omitempty"`
	Low        string `json:"low,omitempty"`
	High       string `json:"high,omitempty"`
	Limit      int    `json:"limit,omitempty"`
	TTLSeconds int    `json:"ttl_seconds,omitempty"`
}

// StreamQuery starts or resumes a follow or late stream for one consumer.
type StreamQuery struct {
	Consumer string `json:"consumer"`
	Limit    int    `json:"limit,omitempty"`
}

type Page struct {
	Lane       string               `json:"lane"`
	Generation int64                `json:"generation"`
	Route      publish.Route        `json:"route"`
	Ticket     string               `json:"ticket"`
	ExpiresAt  time.Time            `json:"expires_at"`
	Records    []stableorder.Record `json:"records"`
	Next       string               `json:"next,omitempty"`
	IO         ReadIO               `json:"io"`
}

// StreamPage is a follow or late continuation. The physical generation is
// reported for observability, but the token is not tied to it, so a route
// change does not invalidate an exporter's position.
type StreamPage struct {
	Lane       string               `json:"lane"`
	Consumer   string               `json:"consumer"`
	Mode       string               `json:"mode"`
	Generation int64                `json:"generation"`
	Route      publish.Route        `json:"route"`
	Boundary   stableorder.Mark     `json:"boundary"`
	Records    []stableorder.Record `json:"records"`
	Next       string               `json:"next,omitempty"`
	Done       bool                 `json:"done"`
	IO         ReadIO               `json:"io"`
}

type ReadIO struct {
	Objects  int      `json:"objects"`
	Bytes    int64    `json:"bytes"`
	Scanned  int64    `json:"scanned"`
	Receipts []string `json:"receipts"`
}

func validRange(low, high string) bool {
	return len(low) <= stableorder.MaxKey && len(high) <= stableorder.MaxKey &&
		(low == "" || high == "" || low < high)
}

func parseLimit(limit int) (int, error) {
	if limit == 0 {
		return DefaultLimit, nil
	}
	if limit < 0 || limit > MaxLimit {
		return 0, errors.New("invalid page limit")
	}
	return limit, nil
}

func (r Reader) First(ctx context.Context, lane string, query Query) (Page, error) {
	limit, err := parseLimit(query.Limit)
	if err != nil {
		return Page{}, err
	}
	if !validRange(query.Low, query.High) || query.Generation < 0 {
		return Page{}, errors.New("invalid page range or generation")
	}
	if query.TTLSeconds < 0 || query.TTLSeconds > 24*60*60 {
		return Page{}, errors.New("invalid ticket duration")
	}
	ttl := DefaultTTL
	if query.TTLSeconds != 0 {
		ttl = time.Duration(query.TTLSeconds) * time.Second
	}
	generation, err := r.Store.GenerationForLane(ctx, lane, query.Generation)
	if err != nil {
		return Page{}, err
	}
	ticket, err := NewTicket()
	if err != nil {
		return Page{}, err
	}
	pin, err := r.Store.Pin(ctx, lane, generation.ID, ticket, ttl)
	if err != nil {
		return Page{}, err
	}
	position := Position{Ticket: ticket, Low: query.Low, High: query.High}
	page, err := r.read(ctx, generation, pin, position, limit)
	if err != nil {
		_ = r.Store.RevokePin(ctx, ticket)
	}
	return page, err
}

func (r Reader) Next(ctx context.Context, lane, token string, maxRows int) (Page, error) {
	limit, err := parseLimit(maxRows)
	if err != nil {
		return Page{}, err
	}
	pos, err := r.Codec.Decode(token)
	if err != nil {
		return Page{}, err
	}
	if pos.Mode != ModePage {
		return Page{}, errors.New("not a page continuation")
	}
	pin, err := r.Store.GetPin(ctx, pos.Ticket)
	if err != nil {
		return Page{}, err
	}
	if lane != pin.Lane {
		return Page{}, publish.ErrNotFound
	}
	gen, err := r.Store.GenerationForLane(ctx, lane, pin.Generation)
	if err != nil {
		return Page{}, err
	}
	return r.read(ctx, gen, pin, pos, limit)
}

func (r Reader) read(ctx context.Context, gen publish.Generation, pin publish.Pin, at Position, limit int) (Page, error) {
	out := Page{Lane: gen.Lane, Route: gen.Route, Generation: gen.ID, Ticket: pin.Ticket,
		ExpiresAt: pin.ExpiresAt, Records: make([]stableorder.Record, 0, limit)}
	for index := at.Page; index < len(gen.Pages); index++ {
		if err := ctx.Err(); err != nil {
			return Page{}, err
		}
		object := gen.Pages[index]
		rows, err := r.readObject(ctx, object)
		if err != nil {
			return Page{}, fmt.Errorf("generation %d page %d: %w", gen.ID, index, err)
		}
		out.IO.Objects++
		out.IO.Bytes += object.Bytes
		out.IO.Scanned += int64(len(rows))
		out.IO.Receipts = append(out.IO.Receipts, object.ID)
		start := 0
		if index == at.Page {
			start = at.Offset
		}
		if start > len(rows) {
			return Page{}, errors.New("cursor offset exceeds page")
		}
		for i := start; i < len(rows); i++ {
			record := rows[i]
			if !stableorder.Contains(record.Key, at.Low, at.High) {
				continue
			}
			if len(out.Records) == limit {
				at.Page, at.Offset = index, i
				out.Next, err = r.Codec.Encode(at)
				return out, err
			}
			out.Records = append(out.Records, record)
		}
	}
	return out, nil
}

func (r Reader) readObject(ctx context.Context, object runwriter.Descriptor) ([]stableorder.Record, error) {
	body, err := r.Objects.Open(ctx, object.ID)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	rows, err := stableorder.ReadAll(body, MaxLimit)
	if err != nil {
		return nil, err
	}
	if int64(len(rows)) != object.Bounds.Count {
		return nil, errors.New("page row receipt mismatch")
	}
	if len(rows) != 0 && (rows[0].Key != object.Bounds.First || rows[len(rows)-1].Key != object.Bounds.Last) {
		return nil, errors.New("page key receipt mismatch")
	}
	return rows, nil
}

// Follow returns the next ordered batch of the main stream for a consumer.
//
// The main stream carries records the exporter still owes:
//   - every base-generation record that sorts after the confirmed boundary
//     (the remaining old records), and
//   - every record sealed after the base generation whose key sorts after the
//     confirmed boundary key (newly added tail records).
//
// Records already delivered (base records at or before the boundary) are never
// repeated, and records at keys inside the delivered interval from newer leaves
// are left to the late stream. Because the stream merges the sealed leaves
// rather than a pinned generation, a route change does not interrupt it.
func (r Reader) Follow(ctx context.Context, lane string, query StreamQuery) (StreamPage, error) {
	limit, err := parseLimit(query.Limit)
	if err != nil {
		return StreamPage{}, err
	}
	if !publish.ValidLabel(query.Consumer) {
		return StreamPage{}, errors.New("invalid consumer")
	}
	return r.stream(ctx, lane, query.Consumer, nil, limit, ModeFollow)
}

func (r Reader) FollowNext(ctx context.Context, lane, token string, maxRows int) (StreamPage, error) {
	return r.streamNext(ctx, lane, token, maxRows, ModeFollow)
}

// Late returns records sealed after the base generation that sort inside the
// already-delivered interval: their keys are at or before the confirmed
// boundary key. They are retrievable separately from the main stream and stay
// available after a restart, a repeated confirmation, or a route change.
func (r Reader) Late(ctx context.Context, lane string, query StreamQuery) (StreamPage, error) {
	limit, err := parseLimit(query.Limit)
	if err != nil {
		return StreamPage{}, err
	}
	if !publish.ValidLabel(query.Consumer) {
		return StreamPage{}, errors.New("invalid consumer")
	}
	return r.stream(ctx, lane, query.Consumer, nil, limit, ModeLate)
}

func (r Reader) LateNext(ctx context.Context, lane, token string, maxRows int) (StreamPage, error) {
	return r.streamNext(ctx, lane, token, maxRows, ModeLate)
}

func (r Reader) streamNext(ctx context.Context, lane, token string, maxRows int, mode string) (StreamPage, error) {
	limit, err := parseLimit(maxRows)
	if err != nil {
		return StreamPage{}, err
	}
	pos, err := r.Codec.Decode(token)
	if err != nil {
		return StreamPage{}, err
	}
	if pos.Mode != mode {
		return StreamPage{}, errors.New("continuation mode does not match")
	}
	return r.stream(ctx, lane, pos.Consumer, pos.Last, limit, mode)
}

func (r Reader) stream(ctx context.Context, lane, consumer string, after *stableorder.Mark, limit int, mode string) (StreamPage, error) {
	progress, err := r.Store.Consumer(ctx, lane, consumer)
	if err != nil {
		return StreamPage{}, err
	}
	gen, err := r.Store.Current(ctx, lane)
	if err != nil {
		return StreamPage{}, err
	}
	baseGen, err := r.Store.Generation(ctx, progress.Base)
	if err != nil {
		return StreamPage{}, err
	}
	base := make(map[int64]bool, len(baseGen.Leaves))
	for _, id := range baseGen.Leaves {
		base[id] = true
	}
	leaves, err := r.Store.SealedLeaves(ctx, lane)
	if err != nil {
		return StreamPage{}, err
	}
	sources := make([]runwriter.Source, 0, len(leaves))
	for _, leaf := range leaves {
		// The late stream only looks at leaves sealed after the base
		// generation; the main stream must see every leaf.
		if mode == ModeLate && base[leaf.ID] {
			continue
		}
		sources = append(sources, runwriter.FromObject(r.Objects, leaf.Run))
	}
	start := stableorder.Mark{}
	if after != nil {
		start = *after
	}
	out := StreamPage{Lane: lane, Consumer: consumer, Mode: mode, Generation: gen.ID,
		Route: gen.Route, Boundary: progress.Boundary, Records: make([]stableorder.Record, 0, limit)}
	out.IO = ReadIO{Objects: len(sources), Receipts: make([]string, 0, len(sources))}
	for _, leaf := range leaves {
		if mode == ModeLate && base[leaf.ID] {
			continue
		}
		out.IO.Bytes += leaf.Run.Bytes
		out.IO.Scanned += leaf.Run.Bounds.Count
		out.IO.Receipts = append(out.IO.Receipts, leaf.Run.ID)
	}
	cur := start
	streams, closeAll, err := runwriter.OpenSources(ctx, sources)
	if err != nil {
		return StreamPage{}, err
	}
	defer closeAll()
	err = stableorder.Merge(ctx, streams, func(record stableorder.Record) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		mark := stableorder.MarkFor(record)
		if !belongs(record, mark, base[record.Origin.Leaf], progress.Boundary, mode) {
			return nil
		}
		if stableorder.CompareMark(mark, start) <= 0 {
			return nil
		}
		if len(out.Records) == limit {
			token, err := r.Codec.Encode(Position{Consumer: consumer, Mode: mode, Last: &cur})
			if err != nil {
				return err
			}
			out.Next = token
			return errBatchFull
		}
		out.Records = append(out.Records, record)
		cur = mark
		return nil
	})
	if err != nil && !errors.Is(err, errBatchFull) {
		return StreamPage{}, err
	}
	if errors.Is(err, errBatchFull) {
		return out, nil
	}
	out.Done = true
	return out, nil
}

// belongs reports whether a merged record is owed on the requested stream.
// The confirmed boundary is the single durable line for both streams.
//
// Main stream: every sealed record strictly after the boundary — the remaining
// old records in base leaves and newly sealed tail records in any leaf.
// Records at or before the boundary were delivered and are never repeated.
//
// Late stream: records from leaves sealed after the base generation whose key
// is at or before the boundary key — keys that arrived inside the interval
// already delivered. They sort at or before the boundary and so cannot collide
// with the main stream.
func belongs(record stableorder.Record, mark stableorder.Mark, inBase bool, boundary stableorder.Mark,
	mode string) bool {
	if stableorder.CompareMark(mark, boundary) <= 0 {
		// At or before the boundary: delivered, except a late key from a new
		// leaf that the late stream may still return.
		return mode == ModeLate && !inBase && record.Key <= boundary.Key
	}
	return mode == ModeFollow
}
