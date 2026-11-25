package merge

import (
	"context"
	"errors"
	"fmt"

	"sortferry/publish"
	"sortferry/runwriter"
)

var ErrInterrupted = errors.New("executor stopped after a durable stage")

const (
	LegacyFanIn = 4
	StripeCount = 3
	StripeFanIn = 8
)

type Engine struct {
	Store  *publish.Store
	Writer runwriter.Producer
}

type StageHook func(publish.Stage) error

type execution struct {
	writer runwriter.Producer
	index  int
	hook   StageHook
}

func (e Engine) Execute(ctx context.Context, build publish.Build, hook StageHook) ([]runwriter.Descriptor, error) {
	if build.Phase != publish.Running {
		return nil, errors.New("executor requires a claimed build")
	}
	leaves, err := e.Store.Leaves(ctx, build.Lane, build.Leaves)
	if err != nil {
		return nil, err
	}
	if len(leaves) != len(build.Leaves) {
		return nil, errors.New("build snapshot lost sealed leaves")
	}
	input := make([]runwriter.Descriptor, len(leaves))
	for i, leaf := range leaves {
		if leaf.ID != build.Leaves[i] {
			return nil, errors.New("leaf snapshot membership changed")
		}
		input[i] = leaf.Run
	}
	work := execution{writer: e.Writer, hook: hook}
	var root runwriter.Descriptor
	switch build.Route {
	case publish.Legacy:
		root, err = work.legacy(ctx, input)
	case publish.Segmented:
		root, err = work.segmented(ctx, input)
	default:
		return nil, errors.New("unknown build route")
	}
	if err != nil {
		return nil, err
	}
	if root.Bounds.Count != build.ExpectedRows {
		return nil, fmt.Errorf("merged %d source rows, expected %d", root.Bounds.Count, build.ExpectedRows)
	}
	if root.ID == "" {
		return nil, nil
	}
	return work.cutPages(ctx, root, build.PageRows)
}

func (x *execution) stage(ctx context.Context, name string, input []runwriter.Descriptor) (runwriter.Descriptor, error) {
	out, err := x.writer.Merge(ctx, input)
	if err != nil {
		return runwriter.Descriptor{}, fmt.Errorf("%s: %w", name, err)
	}
	stage := publish.Stage{Index: x.index, Name: name, Inputs: len(input), Output: out}
	for _, item := range input {
		stage.ReadBytes += item.Bytes
	}
	if err := x.record(stage); err != nil {
		return out, err
	}
	return out, nil
}

func (x *execution) record(stage publish.Stage) error {
	if x.hook != nil {
		if err := x.hook(stage); err != nil {
			return err
		}
	}
	x.index++
	return nil
}

func (x *execution) legacy(ctx context.Context, input []runwriter.Descriptor) (runwriter.Descriptor, error) {
	return x.layers(ctx, "legacy", input, LegacyFanIn)
}

func (x *execution) layers(ctx context.Context, prefix string, input []runwriter.Descriptor, fanIn int) (runwriter.Descriptor, error) {
	if len(input) == 0 {
		return runwriter.Descriptor{}, nil
	}
	for level := 0; len(input) > 1; level++ {
		next := make([]runwriter.Descriptor, 0, (len(input)+fanIn-1)/fanIn)
		for start := 0; start < len(input); start += fanIn {
			end := min(start+fanIn, len(input))
			group := input[start:end]
			if len(group) == 1 {
				next = append(next, group[0])
				continue
			}
			name := fmt.Sprintf("%s-level-%d-%d", prefix, level, start/fanIn)
			material, err := x.stage(ctx, name, group)
			if err != nil {
				return runwriter.Descriptor{}, err
			}
			next = append(next, material)
		}
		input = next
	}
	return input[0], nil
}

func (x *execution) segmented(ctx context.Context, input []runwriter.Descriptor) (runwriter.Descriptor, error) {
	if len(input) < 2 {
		return x.layers(ctx, "segment", input, StripeFanIn)
	}
	var stripes [StripeCount][]runwriter.Descriptor
	for i, source := range input {
		slot := i % StripeCount
		stripes[slot] = append(stripes[slot], source)
	}
	roots := make([]runwriter.Descriptor, 0, StripeCount)
	for i := range stripes {
		if len(stripes[i]) == 0 {
			continue
		}
		root, err := x.layers(ctx, fmt.Sprintf("segment-%d", i), stripes[i], StripeFanIn)
		if err != nil {
			return runwriter.Descriptor{}, err
		}
		roots = append(roots, root)
	}
	return x.stage(ctx, "segmented-join", roots)
}
