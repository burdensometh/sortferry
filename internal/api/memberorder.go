package api

import (
	"errors"
	"net/http"

	"sortferry/verify"
)

func (s *Server) memberOrder(r *http.Request) (any, error) {
	query := r.URL.Query()
	var existing, candidate verify.ExitSelection
	if raw := query.Get("left"); raw != "" {
		id, err := positiveID(raw)
		if err != nil {
			return nil, err
		}
		existing.Generation = id
	}
	selected := 0
	if raw := query.Get("right"); raw != "" {
		id, err := positiveID(raw)
		if err != nil {
			return nil, err
		}
		candidate.Generation = id
		selected++
	}
	if raw := query.Get("build"); raw != "" {
		id, err := positiveID(raw)
		if err != nil {
			return nil, err
		}
		candidate.Build = id
		selected++
	}
	if selected != 1 {
		return nil, errors.New("select exactly one candidate generation or build")
	}
	var result any
	err := s.Store.WhileProducing(r.Context(), func() error {
		var err error
		result, err = s.Audit.MemberOrder(r.Context(), r.PathValue("lane"), existing, candidate,
			query.Get("low"), query.Get("high"))
		return err
	})
	return result, err
}
