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
