package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sortferry/cursor"
	"sortferry/internal/api"
	"sortferry/merge"
	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/verify"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	err := command(ctx, log, os.Args[1:])
	switch {
	case err == nil, errors.Is(err, context.Canceled):
	case errors.Is(err, merge.ErrInterrupted):
		log.Warn("executor stopped", "error", err)
		os.Exit(75)
	case errors.Is(err, publish.ErrIdle):
		log.Info("no pending build", "error", err)
		os.Exit(3)
	default:
		log.Error("command failed", "error", err)
		os.Exit(1)
	}
}

func command(ctx context.Context, log *slog.Logger, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: sortferry {objects|serve|worker|inspect|transfer|pack|adopt|catalog|archive}")
	}
	switch args[0] {
	case "objects":
		return objects(ctx, log, args[1:])
	case "serve":
		return serve(ctx, log, args[1:])
	case "worker":
		return worker(ctx, log, args[1:])
	case "inspect":
		return inspect(ctx, args[1:], os.Stdout)
	case "transfer":
		return transfer(ctx, args[1:], os.Stdout)
	case "pack":
		return pack(ctx, args[1:], os.Stdout)
	case "adopt":
		return adopt(ctx, args[1:], os.Stdout)
	case "catalog":
		return catalog(ctx, args[1:], os.Stdout)
	case "archive":
		return archive(ctx, args[1:], os.Stdout)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

type common struct {
	dsn     string
	objects string
	scratch string
}

func configure(flags *flag.FlagSet) *common {
	opts := new(common)
	flags.StringVar(&opts.dsn, "dsn", os.Getenv("SORTFERRY_DSN"), "PostgreSQL connection string")
	flags.StringVar(&opts.objects, "objects", os.Getenv("SORTFERRY_OBJECTS"), "object service HTTP URL")
	flags.StringVar(&opts.scratch, "scratch", os.Getenv("SORTFERRY_SCRATCH"), "writable scratch directory")
	return opts
}

func (c common) open(ctx context.Context) (*publish.Store, *runwriter.Remote, error) {
	if c.dsn == "" {
		return nil, nil, errors.New("configure SORTFERRY_DSN")
	}
	if c.scratch != "" {
		if err := os.MkdirAll(c.scratch, 0750); err != nil {
			return nil, nil, err
		}
	}
	objects, err := runwriter.NewRemote(c.objects)
	if err != nil {
		return nil, nil, err
	}
	deadline, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	store, err := publish.Open(deadline, c.dsn)
	return store, objects, err
}

func parse(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	return nil
}

func objects(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet("objects", flag.ContinueOnError)
	root := flags.String("root", "./var/objects", "object volume")
	addr := flags.String("addr", "127.0.0.1:8091", "listen address")
	if err := parse(flags, args); err != nil {
		return err
	}
	disk, err := runwriter.OpenDisk(*root)
	if err != nil {
		return err
	}
	return listen(ctx, log, *addr, runwriter.Handler(disk))
}

func serve(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	opts := configure(flags)
	addr := flags.String("addr", "127.0.0.1:8090", "listen address")
	key := flags.String("cursor-key", os.Getenv("SORTFERRY_CURSOR_KEY"), "stable cursor signing key")
	chunk := flags.Int("chunk", 512, "records per initial spill")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *chunk < 1 || *chunk > 100000 {
		return errors.New("invalid spill chunk size")
	}
	codec, err := cursor.NewCodec(*key)
	if err != nil {
		return err
	}
	store, blobs, err := opts.open(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	server := &api.Server{
		Store: store, Writer: runwriter.Writer{Objects: blobs, Scratch: opts.scratch, ChunkRows: *chunk},
		Cursor: cursor.Reader{Store: store, Objects: blobs, Codec: codec},
		Audit:  verify.Auditor{Store: store, Objects: blobs}, Log: log,
	}
	return listen(ctx, log, *addr, server.Handler())
}

func listen(ctx context.Context, log *slog.Logger, addr string, handler http.Handler) error {
	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 90 * time.Second,
		WriteTimeout: 180 * time.Second, IdleTimeout: 60 * time.Second,
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	log.Info("listening", "address", listener.Addr().String())
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}

func worker(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet("worker", flag.ContinueOnError)
	opts := configure(flags)
	owner := flags.String("owner", "worker", "executor identity")
	id := flags.Int64("build", 0, "claim only this build")
	once := flags.Bool("once", false, "stop after one eligible build")
	stopAfter := flags.Int("stop-after-stage", 0, "checkpoint and exit after this many stages")
	idle := flags.Duration("idle", 200*time.Millisecond, "queue polling interval")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *id < 0 || *stopAfter < 0 || *idle <= 0 || !publish.ValidLabel(*owner) {
		return errors.New("invalid worker options")
	}
	store, blobs, err := opts.open(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	executor := merge.Worker{Engine: merge.Engine{
		Store: store, Writer: runwriter.Producer{Objects: blobs, Scratch: opts.scratch}},
		Owner: *owner, Idle: *idle, Log: log}
	if *id == 0 && !*once && *stopAfter == 0 {
		return executor.Loop(ctx)
	}
	result, err := executor.Once(ctx, *id, func(stage publish.Stage) error {
		log.Info("stage stored", "build", *id, "stage", stage.Name, "index", stage.Index,
			"object", stage.Output.ID, "read_bytes", stage.ReadBytes)
		if *stopAfter == stage.Index+1 {
			return merge.ErrInterrupted
		}
		return nil
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

func inspect(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("inspect", flag.ContinueOnError)
	objects := flags.String("objects", os.Getenv("SORTFERRY_OBJECTS"), "object service HTTP URL")
	id := flags.String("id", "", "object identifier")
	limit := flags.Int64("limit", 0, "maximum decoded records to include")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *limit < 0 || *limit > 2048 {
		return errors.New("invalid output sample limit")
	}
	remote, err := runwriter.NewRemote(*objects)
	if err != nil {
		return err
	}
	result, err := verify.Inspect(ctx, remote, *id, *limit)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}

func transfer(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("transfer", flag.ContinueOnError)
	objects := flags.String("objects", os.Getenv("SORTFERRY_OBJECTS"), "object service HTTP URL")
	action := flags.String("action", "", "copy-out or copy-in")
	file := flags.String("file", "", "local snapshot path")
	id := flags.String("id", "", "expected object identifier")
	if err := parse(flags, args); err != nil {
		return err
	}
	remote, err := runwriter.NewRemote(*objects)
	if err != nil {
		return err
	}
	result, err := runwriter.Transfer(ctx, remote, *action, *id, *file)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}
