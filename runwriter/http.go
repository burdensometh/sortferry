package runwriter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type Remote struct {
	base string
	http *http.Client
}

func NewRemote(address string) (*Remote, error) {
	parsed, err := url.Parse(address)
	if err != nil {
		return nil, err
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
		parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("object service address must be an HTTP base URL")
	}
	return &Remote{
		base: strings.TrimRight(address, "/"),
		http: &http.Client{Timeout: 5 * time.Minute},
	}, nil
}

func (r *Remote) request(ctx context.Context, method, path string, input io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, r.base+path, input)
	if err != nil {
		return nil, err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	res, err := r.http.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return res, nil
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		return nil, ErrMissing
	}
	body, _ := io.ReadAll(io.LimitReader(res.Body, 2048))
	return nil, fmt.Errorf("object service: %s: %s", res.Status, strings.TrimSpace(string(body)))
}

func (r *Remote) Put(ctx context.Context, input io.Reader) (Object, error) {
	res, err := r.request(ctx, http.MethodPost, "/objects", input)
	if err != nil {
		return Object{}, err
	}
	defer res.Body.Close()
	var object Object
	if err := json.NewDecoder(res.Body).Decode(&object); err != nil {
		return Object{}, err
	}
	if !ValidID(object.ID) || object.Bytes < 0 {
		return Object{}, errors.New("invalid object receipt")
	}
	return object, nil
}

func (r *Remote) Open(ctx context.Context, id string) (io.ReadCloser, error) {
	if !ValidID(id) {
		return nil, errors.New("invalid object ID")
	}
	res, err := r.request(ctx, http.MethodGet, "/objects/"+id, nil)
	if err != nil {
		return nil, err
	}
	return res.Body, nil
}

func (r *Remote) Stat(ctx context.Context, id string) (Object, error) {
	if !ValidID(id) {
		return Object{}, errors.New("invalid object ID")
	}
	res, err := r.request(ctx, http.MethodHead, "/objects/"+id, nil)
	if err != nil {
		return Object{}, err
	}
	defer res.Body.Close()
	if res.ContentLength < 0 {
		return Object{}, errors.New("missing object length")
	}
	return Object{ID: id, Bytes: res.ContentLength}, nil
}

func (r *Remote) Delete(ctx context.Context, id string) error {
	if !ValidID(id) {
		return errors.New("invalid object ID")
	}
	res, err := r.request(ctx, http.MethodDelete, "/objects/"+id, nil)
	if err != nil {
		return err
	}
	return res.Body.Close()
}

func (r *Remote) Inventory(ctx context.Context) ([]StoredObject, error) {
	res, err := r.request(ctx, http.MethodGet, "/objects", nil)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var records []StoredObject
	err = json.NewDecoder(res.Body).Decode(&records)
	return records, err
}

func Handler(objects Objects) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /objects", func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > MaxObjectBytes {
			http.Error(w, "object too large", http.StatusRequestEntityTooLarge)
			return
		}
		object, err := objects.Put(r.Context(), r.Body)
		if err != nil {
			objectError(w, err)
			return
		}
		objectJSON(w, http.StatusCreated, object)
	})
	mux.HandleFunc("GET /objects", func(w http.ResponseWriter, r *http.Request) {
		entries, err := objects.Inventory(r.Context())
		if err != nil {
			objectError(w, err)
			return
		}
		objectJSON(w, http.StatusOK, entries)
	})
	mux.HandleFunc("HEAD /objects/{id}", func(w http.ResponseWriter, r *http.Request) {
		object, err := objects.Stat(r.Context(), r.PathValue("id"))
		if err != nil {
			objectError(w, err)
			return
		}
		setObjectHeaders(w, object)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /objects/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		object, err := objects.Stat(r.Context(), id)
		if err != nil {
			objectError(w, err)
			return
		}
		body, err := objects.Open(r.Context(), id)
		if err != nil {
			objectError(w, err)
			return
		}
		defer body.Close()
		setObjectHeaders(w, object)
		_, _ = io.Copy(w, body)
	})
	mux.HandleFunc("DELETE /objects/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := objects.Delete(r.Context(), r.PathValue("id")); err != nil {
			objectError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func objectJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func setObjectHeaders(w http.ResponseWriter, object Object) {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(object.Bytes, 10))
	w.Header().Set("ETag", fmt.Sprintf("%q", object.ID))
}

func objectError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrMissing) {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	http.Error(w, err.Error(), http.StatusBadRequest)
}
