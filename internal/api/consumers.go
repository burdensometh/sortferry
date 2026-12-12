package api

import (
	"errors"
	"net/http"
	"strconv"

	"sortferry/cursor"
	"sortferry/stableorder"
)

// consumerBody is the confirmation request. Boundary is inclusive: every
// record at or before the mark has been consumed. A client that only knows the
// last delivered key may send boundary_key instead of a full mark. Base is only
// read on the very first confirmation; later confirmations keep the original
// boundary so a repeat or route change judges progress against the same line.
type consumerBody struct {
	Boundary    *stableorder.Mark `json:"boundary"`
	BoundaryKey string            `json:"boundary_key,omitempty"`
	Base        int64             `json:"base_generation,omitempty"`
}

func (s *Server) consumers(r *http.Request) (any, error) {
	return s.Store.Consumers(r.Context(), r.PathValue("lane"))
}

func (s *Server) consumer(r *http.Request) (any, error) {
	return s.Store.Consumer(r.Context(), r.PathValue("lane"), r.PathValue("name"))
}

func (s *Server) confirm(r *http.Request) (any, error) {
	var body consumerBody
	if err := readJSON(r, &body); err != nil {
		return nil, err
	}
	mark := stableorder.KeyMark(body.BoundaryKey)
	if body.Boundary != nil {
		mark = *body.Boundary
	}
	if mark.IsZero() {
		return nil, errors.New("confirmation requires a boundary")
	}
	consumer, created, err := s.Store.Confirm(r.Context(), r.PathValue("lane"),
		r.PathValue("name"), mark, body.Base)
	if err != nil {
		return nil, err
	}
	return map[string]any{"consumer": consumer, "created": created}, nil
}

func (s *Server) followStart(r *http.Request) (any, error) {
	var query cursor.StreamQuery
	if err := readJSON(r, &query); err != nil {
		return nil, err
	}
	var page cursor.StreamPage
	err := s.Store.WhileProducing(r.Context(), func() error {
		var err error
		page, err = s.Cursor.Follow(r.Context(), r.PathValue("lane"), query)
		return err
	})
	return page, err
}

func (s *Server) followNext(r *http.Request) (any, error) {
	limit, err := streamLimit(r)
	if err != nil {
		return nil, err
	}
	var page cursor.StreamPage
	err = s.Store.WhileProducing(r.Context(), func() error {
		var err error
		page, err = s.Cursor.FollowNext(r.Context(), r.PathValue("lane"),
			r.URL.Query().Get("cursor"), limit)
		return err
	})
	return page, err
}

func (s *Server) lateStart(r *http.Request) (any, error) {
	var query cursor.StreamQuery
	if err := readJSON(r, &query); err != nil {
		return nil, err
	}
	var page cursor.StreamPage
	err := s.Store.WhileProducing(r.Context(), func() error {
		var err error
		page, err = s.Cursor.Late(r.Context(), r.PathValue("lane"), query)
		return err
	})
	return page, err
}

func (s *Server) lateNext(r *http.Request) (any, error) {
	limit, err := streamLimit(r)
	if err != nil {
		return nil, err
	}
	var page cursor.StreamPage
	err = s.Store.WhileProducing(r.Context(), func() error {
		var err error
		page, err = s.Cursor.LateNext(r.Context(), r.PathValue("lane"),
			r.URL.Query().Get("cursor"), limit)
		return err
	})
	return page, err
}

func streamLimit(r *http.Request) (int, error) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return 0, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil {
		return 0, errors.New("invalid page limit")
	}
	return limit, nil
}
