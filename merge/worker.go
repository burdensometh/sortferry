package merge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"sortferry/publish"
)

type Worker struct {
	Engine Engine
	Owner  string
	Idle   time.Duration
	Log    *slog.Logger
}

func (w Worker) Once(ctx context.Context, id int64, hook StageHook) (publish.Build, error) {
	var result publish.Build
	err := w.Engine.Store.WhileProducing(ctx, func() error {
		build, err := w.Engine.Store.Claim(ctx, w.Owner, id)
		if err != nil {
			return err
		}
		result = build
		pages, err := w.Engine.Execute(ctx, build, func(stage publish.Stage) error {
			if err := w.Engine.Store.AddStage(ctx, build.ID, w.Owner, stage); err != nil {
				return err
			}
			if hook != nil {
				return hook(stage)
			}
			return nil
		})
		switch {
		case err == nil:
			completed, err := w.Engine.Store.Complete(ctx, build.ID, w.Owner, pages)
			if err == nil {
				result = completed
			}
			return err
		case errors.Is(err, ErrInterrupted):
			return err
		default:
			finish, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if writeErr := w.Engine.Store.Fail(finish, build.ID, w.Owner, err); writeErr != nil {
				return errors.Join(err, fmt.Errorf("mark build failed: %w", writeErr))
			}
			return err
		}
	})
	return result, err
}

func (w Worker) Loop(ctx context.Context) error {
	if w.Log == nil || w.Idle <= 0 {
		return errors.New("worker logger and idle period required")
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		result, err := w.Once(ctx, 0, nil)
		switch {
		case err == nil:
			w.Log.Info("build ready", "id", result.ID, "lane", result.Lane, "pages", len(result.Pages))
			timer.Reset(0)
		case errors.Is(err, publish.ErrIdle):
			timer.Reset(w.Idle)
		case ctx.Err() != nil:
			return ctx.Err()
		default:
			w.Log.Warn("build attempt failed", "id", result.ID, "error", err)
			timer.Reset(w.Idle)
		}
	}
}
