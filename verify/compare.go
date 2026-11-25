package verify

import (
	"context"
	"errors"
	"fmt"
	"io"

	"sortferry/runwriter"
	"sortferry/stableorder"
)

type Comparison struct {
	Lane         string       `json:"lane"`
	Left         int64        `json:"left"`
	Right        int64        `json:"right"`
	Both         int64        `json:"both"`
	LeftOnly     int64        `json:"left_only"`
	RightOnly    int64        `json:"right_only"`
	Different    int64        `json:"different"`
	LeftObjects  int          `json:"left_objects"`
	RightObjects int          `json:"right_objects"`
	Sample       []Difference `json:"sample"`
}

type Difference struct {
	Kind  string              `json:"kind"`
	Left  *stableorder.Record `json:"left,omitempty"`
	Right *stableorder.Record `json:"right,omitempty"`
}

type generationStream struct {
	store     runwriter.Objects
	pages     []runwriter.Descriptor
	low, high string
	position  int
	open      io.ReadCloser
	dec       *stableorder.Decoder
	read      int
}

func (a Auditor) Compare(ctx context.Context, lane string, left, right int64, low, high string, maxSample int) (Comparison, error) {
	if left <= 0 || right <= 0 || maxSample < 0 || maxSample > 200 ||
		low != "" && high != "" && low >= high {
		return Comparison{}, errors.New("invalid comparison limits or generations")
	}
	old, err := a.Store.GenerationForLane(ctx, lane, left)
	if err != nil {
		return Comparison{}, err
	}
	newer, err := a.Store.GenerationForLane(ctx, lane, right)
	if err != nil {
		return Comparison{}, err
	}
	aRows := generationStream{store: a.Objects, pages: old.Pages, low: low, high: high}
	bRows := generationStream{store: a.Objects, pages: newer.Pages, low: low, high: high}
	defer aRows.close()
	defer bRows.close()
	result := Comparison{Lane: lane, Left: left, Right: right, Sample: make([]Difference, 0, maxSample)}
	for {
		x, xErr := aRows.next(ctx)
		y, yErr := bRows.next(ctx)
		xEnd, yEnd := errors.Is(xErr, io.EOF), errors.Is(yErr, io.EOF)
		if xErr != nil && !xEnd {
			return Comparison{}, fmt.Errorf("left generation: %w", xErr)
		}
		if yErr != nil && !yEnd {
			return Comparison{}, fmt.Errorf("right generation: %w", yErr)
		}
		if xEnd && yEnd {
			break
		}
		var sample Difference
		switch {
		case xEnd:
			result.RightOnly++
			sample = Difference{Kind: "right-tail", Right: &y}
		case yEnd:
			result.LeftOnly++
			sample = Difference{Kind: "left-tail", Left: &x}
		case x == y:
			result.Both++
			continue
		default:
			result.Different++
			sample = Difference{Kind: "position-mismatch", Left: &x, Right: &y}
		}
		if len(result.Sample) < maxSample {
			result.Sample = append(result.Sample, sample)
		}
	}
	result.LeftObjects, result.RightObjects = aRows.read, bRows.read
	return result, nil
}

func (s *generationStream) close() {
	if s.open != nil {
		_ = s.open.Close()
		s.open = nil
		s.dec = nil
	}
}

func (s *generationStream) next(ctx context.Context) (stableorder.Record, error) {
	for {
		if err := ctx.Err(); err != nil {
			return stableorder.Record{}, err
		}
		if s.dec == nil {
			if err := s.openNext(ctx); err != nil {
				return stableorder.Record{}, err
			}
		}
		record, err := s.dec.Read()
		if errors.Is(err, io.EOF) {
			meta := s.pages[s.position-1]
			if s.dec.Bounds() != meta.Bounds || s.dec.Bytes() != meta.Bytes {
				return stableorder.Record{}, fmt.Errorf("object %s does not match page receipt", meta.ID)
			}
			s.close()
			continue
		}
		if err != nil {
			return stableorder.Record{}, err
		}
		if stableorder.Contains(record.Key, s.low, s.high) {
			return record, nil
		}
	}
}

func (s *generationStream) openNext(ctx context.Context) error {
	for s.position < len(s.pages) {
		page := s.pages[s.position]
		s.position++
		if !page.Bounds.Intersects(s.low, s.high) {
			continue
		}
		body, err := s.store.Open(ctx, page.ID)
		if err != nil {
			return err
		}
		dec, err := stableorder.NewDecoder(body)
		if err != nil {
			_ = body.Close()
			return err
		}
		s.open, s.dec = body, dec
		s.read++
		return nil
	}
	return io.EOF
}
