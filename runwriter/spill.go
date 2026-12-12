package runwriter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"sortferry/stableorder"
)

const spillFanIn = 32

type IO struct {
	Spills      int   `json:"spills"`
	SpillPasses int   `json:"spill_passes"`
	SpillWrite  int64 `json:"spill_write"`
	SpillRead   int64 `json:"spill_read"`
	OutputBytes int64 `json:"output_bytes"`
	Records     int64 `json:"records"`
}

type Descriptor struct {
	Object
	Bounds stableorder.Bounds `json:"bounds"`
}

type Writer struct {
	Objects   Objects
	Scratch   string
	ChunkRows int
}

func (w Writer) Write(ctx context.Context, leaf int64, entries []stableorder.Input) (Descriptor, IO, error) {
	rows, err := stableorder.FromInput(leaf, entries)
	if err != nil {
		return Descriptor{}, IO{}, err
	}
	if w.ChunkRows < 1 || w.Objects == nil {
		return Descriptor{}, IO{}, errors.New("invalid writer configuration")
	}
	root, err := os.MkdirTemp(w.Scratch, "spill-")
	if err != nil {
		return Descriptor{}, IO{}, err
	}
	defer os.RemoveAll(root)
	metrics := IO{Records: int64(len(rows))}
	if sortReady(rows) {
		// The batch is already in stable key order (a single swapped adjacent
		// pair was repaired in place), so one sequential pass writes the leaf
		// run and no merge pass has to read the batch back from scratch.
		name, enc, err := writeTemp(root, func(enc *stableorder.Encoder) error {
			for i, record := range rows {
				if i%w.ChunkRows == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if err := enc.Write(record); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return Descriptor{}, metrics, err
		}
		metrics.Spills++
		metrics.SpillWrite += enc.Bytes()
		return w.store(ctx, name, enc, metrics)
	}
	var chunks []string
	for start := 0; start < len(rows); start += w.ChunkRows {
		if err := ctx.Err(); err != nil {
			return Descriptor{}, metrics, err
		}
		end := min(start+w.ChunkRows, len(rows))
		chunk := rows[start:end]
		slices.SortStableFunc(chunk, stableorder.KeyOrder)
		name, enc, err := writeTemp(root, func(enc *stableorder.Encoder) error {
			for _, record := range chunk {
				if err := enc.Write(record); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return Descriptor{}, metrics, err
		}
		chunks = append(chunks, name)
		metrics.Spills++
		metrics.SpillWrite += enc.Bytes()
	}
	for len(chunks) > spillFanIn {
		var next []string
		for i := 0; i < len(chunks); i += spillFanIn {
			group := chunks[i:min(i+spillFanIn, len(chunks))]
			name, enc, err := writeTemp(root, func(enc *stableorder.Encoder) error {
				return mergeLocal(ctx, group, &metrics, enc)
			})
			if err != nil {
				return Descriptor{}, metrics, err
			}
			for _, path := range group {
				if err := os.Remove(path); err != nil {
					return Descriptor{}, metrics, err
				}
			}
			metrics.SpillWrite += enc.Bytes()
			next = append(next, name)
		}
		chunks = next
		metrics.SpillPasses++
	}
	name, enc, err := writeTemp(root, func(enc *stableorder.Encoder) error {
		return mergeLocal(ctx, chunks, &metrics, enc)
	})
	if err != nil {
		return Descriptor{}, metrics, err
	}
	metrics.SpillPasses++
	return w.store(ctx, name, enc, metrics)
}

// store uploads a finished temporary run as the leaf object and completes the
// I/O receipt for it.
func (w Writer) store(ctx context.Context, name string, enc *stableorder.Encoder, metrics IO) (Descriptor, IO, error) {
	file, err := os.Open(name)
	if err != nil {
		return Descriptor{}, metrics, err
	}
	defer file.Close()
	object, err := w.Objects.Put(ctx, file)
	if err != nil {
		return Descriptor{}, metrics, err
	}
	if object.Bytes != enc.Bytes() {
		return Descriptor{}, metrics, errors.New("wrong stored length for leaf")
	}
	metrics.OutputBytes = object.Bytes
	return Descriptor{Object: object, Bounds: enc.Bounds()}, metrics, nil
}

// sortReady reports whether rows is already in stable key order. When the only
// disorder is one swapped adjacent pair, it swaps the pair back in place and
// reports true: that pair has distinct keys, so the repaired sequence is the
// unique stable order and every equal-key group keeps its input order.
func sortReady(rows []stableorder.Record) bool {
	descent := -1
	for i := 0; i+1 < len(rows); i++ {
		if stableorder.KeyOrder(rows[i], rows[i+1]) > 0 {
			if descent >= 0 {
				return false
			}
			descent = i
		}
	}
	if descent < 0 {
		return true
	}
	if descent > 0 && stableorder.KeyOrder(rows[descent-1], rows[descent+1]) > 0 {
		return false
	}
	if descent+2 < len(rows) && stableorder.KeyOrder(rows[descent], rows[descent+2]) > 0 {
		return false
	}
	rows[descent], rows[descent+1] = rows[descent+1], rows[descent]
	return true
}

func writeTemp(root string, fill func(*stableorder.Encoder) error) (_ string, _ *stableorder.Encoder, err error) {
	file, err := os.CreateTemp(root, "run-")
	if err != nil {
		return "", nil, err
	}
	defer func() {
		_ = file.Close()
		if err != nil {
			_ = os.Remove(file.Name())
		}
	}()
	enc, err := stableorder.NewEncoder(file)
	if err != nil {
		return "", nil, err
	}
	if err := fill(enc); err != nil {
		return "", nil, err
	}
	if err := enc.Close(); err != nil {
		return "", nil, err
	}
	if err := file.Close(); err != nil {
		return "", nil, err
	}
	return file.Name(), enc, nil
}

func mergeLocal(ctx context.Context, paths []string, metrics *IO, enc *stableorder.Encoder) error {
	files := make([]*os.File, 0, len(paths))
	defer func() {
		for _, file := range files {
			_ = file.Close()
		}
	}()
	streams := make([]stableorder.Stream, 0, len(paths))
	decoders := make([]*stableorder.Decoder, 0, len(paths))
	for _, name := range paths {
		f, err := os.Open(name)
		if err != nil {
			return err
		}
		files = append(files, f)
		dec, err := stableorder.NewDecoder(f)
		if err != nil {
			return err
		}
		decoders = append(decoders, dec)
		streams = append(streams, dec)
	}
	err := stableorder.Merge(ctx, streams, enc.Write)
	for _, dec := range decoders {
		metrics.SpillRead += dec.Bytes()
	}
	return err
}

type Source struct {
	Input Descriptor
	Open  func(context.Context) (io.ReadCloser, error)
}

func FromObject(objects Objects, input Descriptor) Source {
	return Source{
		Input: input,
		Open: func(ctx context.Context) (io.ReadCloser, error) {
			return objects.Open(ctx, input.ID)
		},
	}
}

func OpenSources(ctx context.Context, sources []Source) ([]stableorder.Stream, func(), error) {
	streams := make([]stableorder.Stream, 0, len(sources))
	handles := make([]io.Closer, 0, len(sources))
	closeAll := func() {
		for _, handle := range handles {
			_ = handle.Close()
		}
	}
	for _, source := range sources {
		body, err := source.Open(ctx)
		if err != nil {
			closeAll()
			return nil, nil, fmt.Errorf("open %s: %w", source.Input.ID, err)
		}
		handles = append(handles, body)
		dec, err := stableorder.NewDecoder(body)
		if err != nil {
			closeAll()
			return nil, nil, fmt.Errorf("decode %s: %w", source.Input.ID, err)
		}
		streams = append(streams, dec)
	}
	return streams, closeAll, nil
}

func Describe(ctx context.Context, objects Objects, id string) (Descriptor, error) {
	body, err := objects.Open(ctx, id)
	if err != nil {
		return Descriptor{}, err
	}
	defer body.Close()
	dec, err := stableorder.NewDecoder(body)
	if err != nil {
		return Descriptor{}, err
	}
	for {
		_, err := dec.Read()
		if errors.Is(err, io.EOF) {
			return Descriptor{Object: Object{ID: id, Bytes: dec.Bytes()}, Bounds: dec.Bounds()}, nil
		}
		if err != nil {
			return Descriptor{}, err
		}
	}
}

func CompareDescriptors(a, b Descriptor) int {
	if v := cmp.Compare(a.Bounds.First, b.Bounds.First); v != 0 {
		return v
	}
	return cmp.Compare(a.ID, b.ID)
}
