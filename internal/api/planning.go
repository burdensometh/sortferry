package api

import (
	"net/http"

	"sortferry/merge"
)

func (s *Server) forecast(r *http.Request) (any, error) {
	name := r.PathValue("lane")
	return merge.Preview(r.Context(), s.Store, name, 0)
}

func (s *Server) comparePlan(r *http.Request) (any, error) {
	id, err := positiveID(r.PathValue("id"))
	if err != nil {
		return nil, err
	}
	build, err := s.Store.Build(r.Context(), id)
	if err != nil {
		return nil, err
	}
	plan, err := merge.Preview(r.Context(), s.Store, build.Lane, build.ID)
	if err != nil {
		return nil, err
	}
	return merge.ComparePlan(plan, build)
}
