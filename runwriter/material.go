package runwriter

import (
	"context"
	"errors"

	"sortferry/stableorder"
)

type Producer struct {
	Objects Objects
	Scratch string
}

func (w Producer) Materialize(ctx context.Context, fill func(func(stableorder.Record) error) error) (Descriptor, error) {
	path, enc, err := writeTemp(w.Scratch, func(enc *stableorder.Encoder) error {
		return fill(enc.Write)
	})
	if err != nil {
		return Descriptor{}, err
	}
	return w.upload(ctx, path, enc)
}

func (w Producer) Merge(ctx context.Context, rows []Descriptor) (Descriptor, error) {
	sources := make([]Source, len(rows))
	for i, row := range rows {
		sources[i] = FromObject(w.Objects, row)
	}
	streams, closeAll, err := OpenSources(ctx, sources)
	if err != nil {
		return Descriptor{}, err
	}
	defer closeAll()
	return w.Materialize(ctx, func(write func(stableorder.Record) error) error {
		return stableorder.Merge(ctx, streams, write)
	})
}

func (w Producer) CopyRows(ctx context.Context, rows []stableorder.Record) (Descriptor, error) {
	return w.Materialize(ctx, func(write func(stableorder.Record) error) error {
		for _, row := range rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := write(row); err != nil {
				return err
			}
		}
		return nil
	})
}

func (w Producer) upload(ctx context.Context, path string, enc *stableorder.Encoder) (Descriptor, error) {
	obj, err := uploadTemp(ctx, w.Objects, path)
	if err != nil {
		return Descriptor{}, err
	}
	if obj.Bytes != enc.Bytes() {
		return Descriptor{}, errors.New("wrong stored length for material")
	}
	return Descriptor{Object: obj, Bounds: enc.Bounds()}, nil
}
