package api

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"sortferry/publish"
)

func (s *Server) timeline(r *http.Request) (any, error) {
	values := r.URL.Query()
	query := publish.EventQuery{Limit: 50, Kind: publish.EventKind(values.Get("kind"))}
	if text := values.Get("limit"); text != "" {
		limit, err := strconv.Atoi(text)
		if err != nil {
			return nil, errors.New("invalid timeline limit")
		}
		query.Limit = limit
	}
	query.BeforeKind = publish.EventKind(values.Get("before_kind"))
	if text := values.Get("before_id"); text != "" {
		id, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return nil, errors.New("invalid timeline cursor ID")
		}
		query.BeforeID = id
	}
	if text := values.Get("before"); text != "" {
		stamp, err := time.Parse(time.RFC3339Nano, text)
		if err != nil {
			return nil, errors.New("invalid timeline cursor timestamp")
		}
		query.Before = stamp
	}
	return s.Store.Timeline(r.Context(), r.PathValue("lane"), query)
}
