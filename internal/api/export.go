package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
)

func (s *Server) compareGenerations(r *http.Request) (any, error) {
	query := r.URL.Query()
	left, err := positiveID(query.Get("left"))
	if err != nil {
		return nil, err
	}
	right, err := positiveID(query.Get("right"))
	if err != nil {
		return nil, err
	}
	sample := 20
	if raw := query.Get("sample"); raw != "" {
		sample, err = strconv.Atoi(raw)
		if err != nil {
			return nil, errors.New("invalid sample size")
		}
	}
	var result any
	err = s.Store.WhileProducing(r.Context(), func() error {
		result, err = s.Audit.Compare(r.Context(), r.PathValue("lane"), left, right, query.Get("low"), query.Get("high"), sample)
		return err
	})
	return result, err
}

type countedWriter struct {
	http.ResponseWriter
	bytes int64
}

func (w *countedWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func (s *Server) export(w http.ResponseWriter, r *http.Request) {
	id, err := generationID(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	stream := &countedWriter{ResponseWriter: w}
	err = s.Store.WhileProducing(r.Context(), func() error {
		gen, err := s.Store.GenerationForLane(r.Context(), r.PathValue("lane"), id)
		if err != nil {
			return err
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Trailer", "Sortferry-Export-Status")
		return s.Audit.Export(r.Context(), gen, stream)
	})
	if err == nil {
		w.Header().Set("Sortferry-Export-Status", "complete")
		return
	}
	if stream.bytes == 0 {
		w.Header().Del("Trailer")
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("Sortferry-Export-Status", "aborted")
	_ = json.NewEncoder(w).Encode(map[string]string{"kind": "error", "error": err.Error()})
}
