package verify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"sortferry/runwriter"
	"sortferry/stableorder"
)

type Inspection struct {
	runwriter.Descriptor
	SourceCount int                  `json:"source_count"`
	Example     []stableorder.Record `json:"example"`
}

func Inspect(ctx context.Context, store runwriter.Objects, id string, limit int64) (Inspection, error) {
	info, err := store.Stat(ctx, id)
	if err != nil {
		return Inspection{}, err
	}
	body, err := store.Open(ctx, id)
	if err != nil {
		return Inspection{}, err
	}
	defer body.Close()
	hash := sha256.New()
	dec, err := stableorder.NewDecoder(io.TeeReader(body, hash))
	if err != nil {
		return Inspection{}, err
	}
	reply := Inspection{Descriptor: runwriter.Descriptor{Object: info},
		Example: make([]stableorder.Record, 0, limit)}
	sources := make(map[int64]bool)
	for {
		if err := ctx.Err(); err != nil {
			return Inspection{}, err
		}
		row, err := dec.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return Inspection{}, err
		}
		sources[row.Origin.Leaf] = true
		if int64(len(reply.Example)) < limit {
			reply.Example = append(reply.Example, row)
		}
	}
	if dec.Bytes() != info.Bytes || hex.EncodeToString(hash.Sum(nil)) != id {
		return Inspection{}, fmt.Errorf("object %s failed verification", id)
	}
	reply.Bounds = dec.Bounds()
	reply.SourceCount = len(sources)
	return reply, nil
}
