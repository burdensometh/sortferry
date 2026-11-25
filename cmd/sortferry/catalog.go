package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"slices"

	"sortferry/publish"
	"sortferry/verify"
)

func catalog(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("catalog", flag.ContinueOnError)
	opts := configure(flags)
	lane := flags.String("lane", "", "lane to inspect")
	action := flags.String("action", "snapshot", "snapshot, diff, groups, or transcript")
	generation := flags.Int64("generation", 0, "generation or current head")
	parent := flags.Int64("parent", 0, "parent generation for diff")
	low := flags.String("low", "", "inclusive group key")
	high := flags.String("high", "", "exclusive group key")
	output := flags.String("output", "", "atomic local output file for transcript")
	if err := parse(flags, args); err != nil {
		return err
	}
	if !publish.ValidLabel(*lane) || *generation < 0 {
		return errors.New("invalid lane or generation")
	}
	store, remote, err := opts.open(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	auditor := verify.Auditor{Store: store, Objects: remote}
	switch *action {
	case "snapshot":
		data, err := snapshot(ctx, store, *lane, *generation)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(data)
	case "diff":
		if *parent <= 0 {
			return errors.New("diff requires a parent generation")
		}
		data, err := auditor.Lineage(ctx, *lane, *parent, *generation)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(data)
	case "groups":
		data, err := auditor.Groups(ctx, *lane, *generation, *low, *high)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(data)
	case "transcript":
		gen, err := store.GenerationForLane(ctx, *lane, *generation)
		if err != nil {
			return err
		}
		if *output == "" {
			return auditor.Export(ctx, gen, out)
		}
		f, err := os.CreateTemp(filepath.Dir(*output), ".sortferry-transcript-")
		if err != nil {
			return err
		}
		defer os.Remove(f.Name())
		err = auditor.Export(ctx, gen, f)
		if err == nil {
			err = f.Sync()
		}
		err = errors.Join(err, f.Close())
		if err == nil {
			err = os.Link(f.Name(), *output)
		}
		return err
	default:
		return errors.New("unknown catalog action")
	}
}

type snapshotResult struct {
	Generation publish.Generation `json:"generation"`
	Build      publish.Build      `json:"build"`
	Leaves     []publish.Leaf     `json:"leaves"`
	Covered    []int64            `json:"covered"`
	Pending    []int64            `json:"pending"`
}

func snapshot(ctx context.Context, store *publish.Store, lane string, id int64) (snapshotResult, error) {
	gen, err := store.GenerationForLane(ctx, lane, id)
	if err != nil {
		return snapshotResult{}, err
	}
	build, err := store.Build(ctx, gen.Build)
	if err != nil {
		return snapshotResult{}, err
	}
	leaves, err := store.Leaves(ctx, lane, nil)
	if err != nil {
		return snapshotResult{}, err
	}
	ids := make([]int64, 0, len(leaves))
	for _, leaf := range leaves {
		ids = append(ids, leaf.ID)
	}
	return snapshotResult{Generation: gen, Build: build, Leaves: leaves, Covered: slices.Clone(gen.Leaves),
		Pending: publish.Difference(ids, gen.Leaves)}, nil
}
