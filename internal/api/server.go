package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"time"

	"sortferry/cursor"
	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/verify"
)

type Server struct {
	Store      *publish.Store
	Writer     runwriter.Writer
	Cursor     cursor.Reader
	Audit      verify.Auditor
	Log        *slog.Logger
	activities runwriter.Activities
}

const maxJSON = 40 << 20

type endpoint func(*http.Request) (any, error)

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", s.wrap(http.StatusOK, s.ready))
	mux.HandleFunc("GET /v1/lanes", s.wrap(http.StatusOK, s.lanes))
	mux.HandleFunc("POST /v1/lanes", s.wrap(http.StatusCreated, s.createLane))
	mux.HandleFunc("GET /v1/lanes/{lane}", s.wrap(http.StatusOK, s.status))
	mux.HandleFunc("GET /v1/lanes/{lane}/timeline", s.wrap(http.StatusOK, s.timeline))
	mux.HandleFunc("PUT /v1/lanes/{lane}/route", s.wrap(http.StatusOK, s.route))
	mux.HandleFunc("GET /v1/lanes/{lane}/leaves", s.wrap(http.StatusOK, s.leaves))
	mux.HandleFunc("POST /v1/lanes/{lane}/leaves", s.wrap(http.StatusCreated, s.seal))
	mux.HandleFunc("GET /v1/leaves/{id}", s.wrap(http.StatusOK, s.leaf))
	mux.HandleFunc("GET /v1/lanes/{lane}/builds", s.wrap(http.StatusOK, s.builds))
	mux.HandleFunc("GET /v1/lanes/{lane}/forecast", s.wrap(http.StatusOK, s.forecast))
	mux.HandleFunc("POST /v1/lanes/{lane}/builds", s.wrap(http.StatusAccepted, s.queue))
	mux.HandleFunc("GET /v1/builds/{id}", s.wrap(http.StatusOK, s.build))
	mux.HandleFunc("POST /v1/builds/{id}/requeue", s.wrap(http.StatusAccepted, s.requeue))
	mux.HandleFunc("POST /v1/builds/{id}/publish", s.wrap(http.StatusCreated, s.activate))
	mux.HandleFunc("GET /v1/builds/{id}/objects", s.wrap(http.StatusOK, s.uses))
	mux.HandleFunc("GET /v1/builds/{id}/plan", s.wrap(http.StatusOK, s.comparePlan))
	mux.HandleFunc("GET /v1/lanes/{lane}/generations", s.wrap(http.StatusOK, s.generations))
	mux.HandleFunc("GET /v1/lanes/{lane}/current", s.wrap(http.StatusOK, s.current))
	mux.HandleFunc("GET /v1/generations/{id}", s.wrap(http.StatusOK, s.generation))
	mux.HandleFunc("POST /v1/lanes/{lane}/pages", s.wrap(http.StatusOK, s.firstPage))
	mux.HandleFunc("GET /v1/lanes/{lane}/pages", s.wrap(http.StatusOK, s.nextPage))
	mux.HandleFunc("GET /v1/lanes/{lane}/consumers", s.wrap(http.StatusOK, s.consumers))
	mux.HandleFunc("GET /v1/lanes/{lane}/consumers/{name}", s.wrap(http.StatusOK, s.consumer))
	mux.HandleFunc("PUT /v1/lanes/{lane}/consumers/{name}", s.wrap(http.StatusOK, s.confirm))
	mux.HandleFunc("POST /v1/lanes/{lane}/follow", s.wrap(http.StatusOK, s.followStart))
	mux.HandleFunc("GET /v1/lanes/{lane}/follow", s.wrap(http.StatusOK, s.followNext))
	mux.HandleFunc("POST /v1/lanes/{lane}/late", s.wrap(http.StatusOK, s.lateStart))
	mux.HandleFunc("GET /v1/lanes/{lane}/late", s.wrap(http.StatusOK, s.lateNext))
	mux.HandleFunc("GET /v1/lanes/{lane}/pins", s.wrap(http.StatusOK, s.pins))
	mux.HandleFunc("PUT /v1/pins/{ticket}", s.wrap(http.StatusOK, s.renew))
	mux.HandleFunc("DELETE /v1/pins/{ticket}", s.wrap(http.StatusOK, s.revoke))
	mux.HandleFunc("GET /v1/lanes/{lane}/audit", s.wrap(http.StatusOK, s.audit))
	mux.HandleFunc("GET /v1/lanes/{lane}/reconcile", s.wrap(http.StatusOK, s.reconcile))
	mux.HandleFunc("GET /v1/lanes/{lane}/compare", s.wrap(http.StatusOK, s.compareGenerations))
	mux.HandleFunc("GET /v1/lanes/{lane}/export", s.export)
	mux.HandleFunc("GET /v1/objects", s.wrap(http.StatusOK, s.inventory))
	mux.HandleFunc("POST /v1/collect", s.wrap(http.StatusOK, s.collect))
	mux.HandleFunc("GET /v1/activity", s.wrap(http.StatusOK, s.activity))
	return mux
}

func (s *Server) wrap(success int, run endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > maxJSON {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request too large"})
			return
		}
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxJSON)
		}
		value, err := run(r)
		if err != nil {
			code := http.StatusBadRequest
			switch {
			case errors.Is(err, context.DeadlineExceeded):
				code = http.StatusGatewayTimeout
			case errors.Is(err, publish.ErrExpired):
				code = http.StatusGone
			case errors.Is(err, publish.ErrNotFound), errors.Is(err, runwriter.ErrMissing):
				code = http.StatusNotFound
			case errors.Is(err, publish.ErrConflict):
				code = http.StatusConflict
			}
			if s.Log != nil {
				s.Log.Debug("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			}
			writeJSON(w, code, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, success, value)
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func readJSON(r *http.Request, body any) error {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(body); err != nil {
		return fmt.Errorf("invalid request body: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("multiple request values")
	}
	return nil
}

func positiveID(raw string) (int64, error) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, errors.New("invalid ID")
	}
	return id, nil
}

func generationID(r *http.Request) (int64, error) {
	raw := r.URL.Query().Get("generation")
	if raw == "" {
		return 0, nil
	}
	return positiveID(raw)
}

func (s *Server) ready(r *http.Request) (any, error) {
	if err := s.Store.Ping(r.Context()); err != nil {
		return nil, err
	}
	return map[string]bool{"ready": true}, nil
}

func (s *Server) lanes(r *http.Request) (any, error) {
	return s.Store.Lanes(r.Context())
}

func (s *Server) status(r *http.Request) (any, error) {
	return s.Store.Status(r.Context(), r.PathValue("lane"))
}

func (s *Server) createLane(r *http.Request) (any, error) {
	var body struct {
		Name     string `json:"name"`
		PageRows int    `json:"page_rows"`
	}
	if err := readJSON(r, &body); err != nil {
		return nil, err
	}
	if body.PageRows == 0 {
		body.PageRows = 128
	}
	return s.Store.CreateLane(r.Context(), body.Name, body.PageRows)
}

func (s *Server) route(r *http.Request) (any, error) {
	var body struct {
		Route publish.Route `json:"route"`
	}
	if err := readJSON(r, &body); err != nil {
		return nil, err
	}
	return s.Store.SetRoute(r.Context(), r.PathValue("lane"), body.Route)
}

func (s *Server) leaves(r *http.Request) (any, error) {
	lane := r.PathValue("lane")
	if _, err := s.Store.Lane(r.Context(), lane); err != nil {
		return nil, err
	}
	return s.Store.Leaves(r.Context(), lane, nil)
}

func (s *Server) leaf(r *http.Request) (any, error) {
	id, err := positiveID(r.PathValue("id"))
	if err != nil {
		return nil, err
	}
	return s.Store.Leaf(r.Context(), id)
}

type SealReply struct {
	publish.Leaf
	Replay bool `json:"replay"`
}

func (s *Server) seal(r *http.Request) (any, error) {
	var body runwriter.Submission
	if err := readJSON(r, &body); err != nil {
		return nil, err
	}
	hash, err := body.InputHash()
	if err != nil {
		return nil, err
	}
	lane := r.PathValue("lane")
	id := s.activities.Begin(lane, body)
	defer s.activities.End(id)
	ctx := r.Context()
	req := publish.SealRequest{Lane: lane, Worker: body.Worker, Request: body.Request, InputHash: hash}
	var result SealReply
	err = s.Store.WhileProducing(ctx, func() error {
		leaf, replay, err := s.Store.Seal(ctx, req, func(allocated int64) (runwriter.Descriptor, runwriter.IO, error) {
			s.activities.Advance(id, "materializing")
			if err := runwriter.Delay(ctx, body.DelayMillis); err != nil {
				return runwriter.Descriptor{}, runwriter.IO{}, err
			}
			return s.Writer.Write(ctx, allocated, body.Records)
		})
		result = SealReply{Leaf: leaf, Replay: replay}
		return err
	})
	return result, err
}

func (s *Server) activity(_ *http.Request) (any, error) {
	values := s.activities.List()
	sort.Slice(values, func(i, j int) bool { return values[i].StartedAt.Before(values[j].StartedAt) })
	return values, nil
}

func (s *Server) builds(r *http.Request) (any, error) {
	return s.Store.Builds(r.Context(), r.PathValue("lane"))
}

func (s *Server) queue(r *http.Request) (any, error) {
	return s.Store.Queue(r.Context(), r.PathValue("lane"))
}

func (s *Server) build(r *http.Request) (any, error) {
	id, err := positiveID(r.PathValue("id"))
	if err != nil {
		return nil, err
	}
	return s.Store.Build(r.Context(), id)
}

func (s *Server) requeue(r *http.Request) (any, error) {
	id, err := positiveID(r.PathValue("id"))
	if err != nil {
		return nil, err
	}
	var body struct {
		Owner string `json:"owner"`
	}
	if err := readJSON(r, &body); err != nil {
		return nil, err
	}
	return s.Store.Requeue(r.Context(), id, body.Owner)
}

func (s *Server) activate(r *http.Request) (any, error) {
	id, err := positiveID(r.PathValue("id"))
	if err != nil {
		return nil, err
	}
	return s.Store.Publish(r.Context(), id)
}

func (s *Server) uses(r *http.Request) (any, error) {
	id, err := positiveID(r.PathValue("id"))
	if err != nil {
		return nil, err
	}
	build, err := s.Store.Build(r.Context(), id)
	if err != nil {
		return nil, err
	}
	return verify.Uses(build, r.URL.Query().Get("object")), nil
}

func (s *Server) generations(r *http.Request) (any, error) {
	return s.Store.Generations(r.Context(), r.PathValue("lane"))
}

func (s *Server) current(r *http.Request) (any, error) {
	return s.Store.Current(r.Context(), r.PathValue("lane"))
}

func (s *Server) generation(r *http.Request) (any, error) {
	id, err := positiveID(r.PathValue("id"))
	if err != nil {
		return nil, err
	}
	return s.Store.Generation(r.Context(), id)
}

func (s *Server) firstPage(r *http.Request) (any, error) {
	var query cursor.Query
	if err := readJSON(r, &query); err != nil {
		return nil, err
	}
	var page cursor.Page
	err := s.Store.WhileProducing(r.Context(), func() error {
		var err error
		page, err = s.Cursor.First(r.Context(), r.PathValue("lane"), query)
		return err
	})
	return page, err
}

func (s *Server) nextPage(r *http.Request) (any, error) {
	raw := r.URL.Query().Get("limit")
	limit := 0
	if raw != "" {
		var err error
		limit, err = strconv.Atoi(raw)
		if err != nil {
			return nil, errors.New("invalid page limit")
		}
	}
	var page cursor.Page
	err := s.Store.WhileProducing(r.Context(), func() error {
		var err error
		page, err = s.Cursor.Next(r.Context(), r.PathValue("lane"), r.URL.Query().Get("cursor"), limit)
		return err
	})
	return page, err
}

func (s *Server) pins(r *http.Request) (any, error) {
	return s.Store.Pins(r.Context(), r.PathValue("lane"))
}

func (s *Server) renew(r *http.Request) (any, error) {
	var query struct {
		TTL int `json:"ttl_seconds"`
	}
	if err := readJSON(r, &query); err != nil {
		return nil, err
	}
	if query.TTL < 1 || query.TTL > 86400 {
		return nil, errors.New("invalid ticket duration")
	}
	return s.Store.RenewPin(r.Context(), r.PathValue("ticket"), time.Duration(query.TTL)*time.Second)
}

func (s *Server) revoke(r *http.Request) (any, error) {
	err := s.Store.RevokePin(r.Context(), r.PathValue("ticket"))
	return map[string]bool{"revoked": err == nil}, err
}

func (s *Server) audit(r *http.Request) (any, error) {
	id, err := generationID(r)
	if err != nil {
		return nil, err
	}
	return s.Audit.Generation(r.Context(), r.PathValue("lane"), id)
}

func (s *Server) reconcile(r *http.Request) (any, error) {
	id, err := generationID(r)
	if err != nil {
		return nil, err
	}
	return s.Audit.Reconcile(r.Context(), r.PathValue("lane"), id)
}

func (s *Server) inventory(r *http.Request) (any, error) {
	return s.Writer.Objects.Inventory(r.Context())
}

func (s *Server) collect(r *http.Request) (any, error) {
	var body struct {
		Age   int  `json:"min_age_seconds"`
		Apply bool `json:"apply"`
	}
	if err := readJSON(r, &body); err != nil {
		return nil, err
	}
	if body.Age < 0 || body.Age > 86400*365 {
		return nil, errors.New("invalid object age")
	}
	return s.Audit.Collect(r.Context(), time.Duration(body.Age)*time.Second, body.Apply)
}
