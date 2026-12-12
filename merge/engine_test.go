package merge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"slices"
	"sync"
	"testing"

	"sortferry/runwriter"
	"sortferry/stableorder"
)

type memoryObjects struct {
	mu    sync.Mutex
	blobs map[string][]byte
}

func newMemoryObjects() *memoryObjects {
	return &memoryObjects{blobs: make(map[string][]byte)}
}

func (m *memoryObjects) Put(_ context.Context, content io.Reader) (runwriter.Object, error) {
	data, err := io.ReadAll(content)
	if err != nil {
		return runwriter.Object{}, err
	}
	sum := sha256.Sum256(data)
	id := hex.EncodeToString(sum[:])
	m.mu.Lock()
	m.blobs[id] = data
	m.mu.Unlock()
	return runwriter.Object{ID: id, Bytes: int64(len(data))}, nil
}

func (m *memoryObjects) Open(_ context.Context, id string) (io.ReadCloser, error) {
	m.mu.Lock()
	data, ok := m.blobs[id]
	m.mu.Unlock()
	if !ok {
		return nil, runwriter.ErrMissing
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (m *memoryObjects) Stat(_ context.Context, id string) (runwriter.Object, error) {
	m.mu.Lock()
	data, ok := m.blobs[id]
	m.mu.Unlock()
	if !ok {
		return runwriter.Object{}, runwriter.ErrMissing
	}
	return runwriter.Object{ID: id, Bytes: int64(len(data))}, nil
}

func (m *memoryObjects) Inventory(context.Context) ([]runwriter.StoredObject, error) {
	return nil, nil
}

func (m *memoryObjects) Delete(context.Context, string) error {
	return nil
}

func readRun(t *testing.T, objects *memoryObjects, desc runwriter.Descriptor) []stableorder.Record {
	t.Helper()
	body, err := objects.Open(context.Background(), desc.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	rows, err := stableorder.ReadAll(body, 1000)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// Both routes must emit equal keys in batch seal order (leaf ID) with the
// original input order inside each batch, even though the segmented route
// stripes its inputs across several partial merges.
func TestRoutesAgreeOnEqualKeyOrder(t *testing.T) {
	ctx := context.Background()
	objects := newMemoryObjects()
	writer := runwriter.Writer{Objects: objects, Scratch: t.TempDir(), ChunkRows: 2}
	batches := [][]stableorder.Input{
		{{Key: "m", Payload: "a3"}, {Key: "k", Payload: "a1"}, {Key: "k", Payload: "a2"}},
		{{Key: "k", Payload: "b1"}, {Key: "z", Payload: "b2"}},
		{{Key: "k", Payload: "c1"}},
		{{Key: "k", Payload: "d2"}, {Key: "k", Payload: "d1"}},
		{{Key: "a", Payload: "e1"}, {Key: "k", Payload: "e2"}},
	}
	input := make([]runwriter.Descriptor, 0, len(batches))
	for i, batch := range batches {
		desc, _, err := writer.Write(ctx, int64(i+1), batch)
		if err != nil {
			t.Fatalf("seal leaf %d: %v", i+1, err)
		}
		input = append(input, desc)
	}
	routes := map[string]func(*execution, context.Context, []runwriter.Descriptor) (runwriter.Descriptor, error){
		"legacy":    (*execution).legacy,
		"segmented": (*execution).segmented,
	}
	// Equal keys ordered by (leaf, offset): a1,a2 from batch 1 first, then
	// b1, c1, d2, d1 (batch 4 keeps its original input order), and e2 from
	// the last-sealed batch.
	want := []struct {
		key     string
		payload string
	}{
		{"a", "e1"},
		{"k", "a1"}, {"k", "a2"}, {"k", "b1"}, {"k", "c1"}, {"k", "d2"}, {"k", "d1"}, {"k", "e2"},
		{"m", "a3"},
		{"z", "b2"},
	}
	var reference []stableorder.Record
	for name, route := range routes {
		work := execution{writer: runwriter.Producer{Objects: objects, Scratch: t.TempDir()}}
		root, err := route(&work, ctx, input)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := readRun(t, objects, root)
		if len(got) != len(want) {
			t.Fatalf("%s: got %d records, want %d", name, len(got), len(want))
		}
		for i, row := range got {
			if row.Key != want[i].key || row.Payload != want[i].payload {
				t.Fatalf("%s: position %d is %s/%s, want %s/%s",
					name, i, row.Key, row.Payload, want[i].key, want[i].payload)
			}
		}
		if reference == nil {
			reference = got
			continue
		}
		if !slices.Equal(reference, got) {
			t.Fatalf("%s: route output differs from reference\n%v\n%v", name, reference, got)
		}
	}
}
