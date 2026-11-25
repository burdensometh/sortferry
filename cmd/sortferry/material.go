package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/stableorder"
	"sortferry/verify"
)

func pack(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("pack", flag.ContinueOnError)
	objects := flags.String("objects", os.Getenv("SORTFERRY_OBJECTS"), "object service HTTP URL")
	scratch := flags.String("scratch", os.Getenv("SORTFERRY_SCRATCH"), "temporary output directory")
	input := flags.String("input", "-", "ordered records as newline-delimited JSON")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *scratch != "" {
		if err := os.MkdirAll(*scratch, 0750); err != nil {
			return err
		}
	}
	remote, err := runwriter.NewRemote(*objects)
	if err != nil {
		return err
	}
	reader := os.Stdin
	if *input != "-" {
		reader, err = os.Open(*input)
		if err != nil {
			return err
		}
		defer reader.Close()
	}
	count := 0
	producer := runwriter.Producer{Objects: remote, Scratch: *scratch}
	desc, err := producer.Materialize(ctx, func(write func(stableorder.Record) error) error {
		lines := bufio.NewScanner(reader)
		lines.Buffer(make([]byte, 4096), stableorder.MaxPayload*7+4096)
		for lines.Scan() {
			if err := ctx.Err(); err != nil {
				return err
			}
			count++
			var row stableorder.Record
			if err := json.Unmarshal(lines.Bytes(), &row); err != nil {
				return fmt.Errorf("line %d: %w", count, err)
			}
			if err := write(row); err != nil {
				return fmt.Errorf("line %d: %w", count, err)
			}
		}
		return lines.Err()
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(desc)
}

type adoptManifest struct {
	Pages []string `json:"pages"`
}

func adopt(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("adopt", flag.ContinueOnError)
	opts := configure(flags)
	id := flags.Int64("build", 0, "queued build to complete")
	owner := flags.String("owner", "import", "executor label")
	input := flags.String("manifest", "-", "JSON manifest containing ordered object IDs")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *id <= 0 || !publish.ValidLabel(*owner) {
		return errors.New("invalid build or owner")
	}
	path := os.Stdin
	if *input != "-" {
		var err error
		path, err = os.Open(*input)
		if err != nil {
			return err
		}
		defer path.Close()
	}
	var manifest adoptManifest
	inputJSON := json.NewDecoder(io.LimitReader(path, 8<<20))
	inputJSON.DisallowUnknownFields()
	if err := inputJSON.Decode(&manifest); err != nil {
		return err
	}
	if err := inputJSON.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("extra import manifest data")
	}
	store, remote, err := opts.open(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	var result publish.Build
	err = store.WhileProducing(ctx, func() error {
		build, err := store.Build(ctx, *id)
		if err != nil {
			return err
		}
		if build.Phase != publish.Queued {
			return fmt.Errorf("%w: build is %s", publish.ErrConflict, build.Phase)
		}
		pages := make([]runwriter.Descriptor, 0, len(manifest.Pages))
		for _, object := range manifest.Pages {
			inspection, err := verify.Inspect(ctx, remote, object, 0)
			if err != nil {
				return err
			}
			if inspection.Bounds.Count > int64(build.PageRows) {
				return fmt.Errorf("object %s exceeds configured page size", object)
			}
			pages = append(pages, inspection.Descriptor)
		}
		build, err = store.Claim(ctx, *owner, *id)
		if err != nil {
			return err
		}
		result, err = store.Complete(ctx, build.ID, *owner, pages)
		if err != nil {
			if failErr := store.Fail(ctx, build.ID, *owner, err); failErr != nil {
				return errors.Join(err, failErr)
			}
		}
		return err
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}
