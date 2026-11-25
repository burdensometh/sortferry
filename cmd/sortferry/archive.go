package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"

	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/verify"
)

func archive(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("archive", flag.ContinueOnError)
	opts := configure(flags)
	mode := flags.String("action", "verify", "save, verify, manifest, or load-objects")
	path := flags.String("file", "", "local bundle path")
	lane := flags.String("lane", "", "lane to save")
	id := flags.Int64("generation", 0, "generation to save, with zero selecting the head")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *path == "" {
		return errors.New("archive requires a bundle path")
	}
	response := json.NewEncoder(out)
	switch *mode {
	case "verify", "manifest":
		bundle, result, err := verify.ReadBundle(ctx, *path)
		if err != nil {
			return err
		}
		if *mode == "verify" {
			return response.Encode(result)
		}
		return response.Encode(bundle)
	case "save":
		if !publish.ValidLabel(*lane) || *id < 0 {
			return errors.New("invalid archive lane or generation")
		}
		store, objects, err := opts.open(ctx)
		if err != nil {
			return err
		}
		defer store.Close()
		client := verify.Auditor{Store: store, Objects: objects}
		var result verify.BundleResult
		err = store.WhileProducing(ctx, func() error {
			bundle, err := client.Bundle(ctx, *lane, *id)
			if err != nil {
				return err
			}
			result, err = client.SaveBundle(ctx, bundle, *path)
			return err
		})
		if err != nil {
			return err
		}
		return response.Encode(result)
	case "load-objects":
		objects, err := runwriter.NewRemote(opts.objects)
		if err != nil {
			return err
		}
		client := verify.Auditor{Objects: objects}
		result, err := client.RestoreBundle(ctx, *path)
		if err != nil {
			return err
		}
		return response.Encode(result)
	default:
		return errors.New("unknown archive action")
	}
}
