package merge

import (
	"context"
	"errors"
	"fmt"

	"sortferry/publish"
)

type PlanItem struct {
	Name       string   `json:"name"`
	Inputs     []string `json:"inputs"`
	Rows       int64    `json:"rows"`
	ReadBytes  int64    `json:"read_bytes"`
	WriteBytes int64    `json:"write_bytes"`
}

type Plan struct {
	Lane            string        `json:"lane"`
	Build           int64         `json:"build,omitempty"`
	Parent          int64         `json:"parent"`
	Route           publish.Route `json:"route"`
	Epoch           int64         `json:"epoch"`
	Leaves          []int64       `json:"leaves"`
	StageCount      int           `json:"stage_count"`
	PageCount       int64         `json:"page_count"`
	Tasks           []PlanItem    `json:"tasks"`
	SourceBytes     int64         `json:"source_bytes"`
	StageReadBytes  int64         `json:"stage_read_bytes"`
	StageWriteBytes int64         `json:"stage_write_bytes"`
	PageBytes       int64         `json:"page_bytes"`
}

type PlanSource interface {
	PlanningSnapshot(context.Context, string, int64) (publish.Build, []publish.Leaf, error)
}

type planInput struct {
	label string
	rows  int64
	bytes int64
}

// The v1 physical stream has a 4-byte header and a 16-byte trailer.
const envelopeBytes = 20

func Preview(ctx context.Context, source PlanSource, lane string, id int64) (Plan, error) {
	job, leaves, err := source.PlanningSnapshot(ctx, lane, id)
	if err != nil {
		return Plan{}, err
	}
	return Calculate(job, leaves)
}

func Calculate(job publish.Build, leaves []publish.Leaf) (Plan, error) {
	p := Plan{
		Lane: job.Lane, Build: job.ID, Parent: job.Parent, Route: job.Route,
		Epoch: job.Epoch, Leaves: job.Leaves, Tasks: make([]PlanItem, 0),
	}
	if job.PageRows < 1 || !job.Route.Valid() || len(job.Leaves) != len(leaves) {
		return Plan{}, errors.New("inconsistent build planning input")
	}
	inputs := make([]planInput, 0, len(leaves))
	for i, leaf := range leaves {
		if leaf.ID != job.Leaves[i] || leaf.Run.Bounds.Count < 1 || leaf.Run.Bytes < envelopeBytes {
			return Plan{}, fmt.Errorf("invalid leaf in build plan at %d", i)
		}
		inputs = append(inputs, planInput{
			label: fmt.Sprintf("leaf-%d", leaf.ID), rows: leaf.Run.Bounds.Count, bytes: leaf.Run.Bytes,
		})
		p.SourceBytes += leaf.Run.Bytes
	}
	var output planInput
	switch job.Route {
	case publish.Legacy:
		output = p.layers("legacy", inputs, LegacyFanIn)
	case publish.Segmented:
		output = p.segments(inputs)
	}
	if output.rows != job.ExpectedRows {
		return Plan{}, errors.New("projected row total differs from build snapshot")
	}
	p.StageCount = len(p.Tasks)
	if output.rows > 0 {
		p.PageCount = (output.rows-1)/int64(job.PageRows) + 1
		p.PageBytes = output.bytes - envelopeBytes + p.PageCount*envelopeBytes
	}
	return p, nil
}

func (p *Plan) layers(prefix string, inputs []planInput, fanIn int) planInput {
	if len(inputs) == 0 {
		return planInput{}
	}
	for depth := 0; len(inputs) > 1; depth++ {
		next := make([]planInput, 0, (len(inputs)+fanIn-1)/fanIn)
		for start := 0; start < len(inputs); start += fanIn {
			group := inputs[start:min(start+fanIn, len(inputs))]
			if len(group) == 1 {
				next = append(next, group[0])
				continue
			}
			name := fmt.Sprintf("%s-level-%d-%d", prefix, depth, start/fanIn)
			next = append(next, p.aggregate(name, group))
		}
		inputs = next
	}
	return inputs[0]
}

func (p *Plan) segments(inputs []planInput) planInput {
	if len(inputs) < 2 {
		return p.layers("segment", inputs, StripeFanIn)
	}
	var stripes [StripeCount][]planInput
	for i, input := range inputs {
		stripe := i % StripeCount
		stripes[stripe] = append(stripes[stripe], input)
	}
	active := make([]planInput, 0, StripeCount)
	for index, stripe := range stripes {
		if len(stripe) > 0 {
			output := p.layers(fmt.Sprintf("segment-%d", index), stripe, StripeFanIn)
			active = append(active, output)
		}
	}
	return p.aggregate("segmented-join", active)
}

func (p *Plan) aggregate(name string, inputs []planInput) planInput {
	item := PlanItem{Name: name, Inputs: make([]string, len(inputs)), WriteBytes: envelopeBytes}
	for index, input := range inputs {
		item.Inputs[index] = input.label
		item.Rows += input.rows
		item.ReadBytes += input.bytes
		item.WriteBytes += input.bytes - envelopeBytes
	}
	p.Tasks = append(p.Tasks, item)
	p.StageReadBytes += item.ReadBytes
	p.StageWriteBytes += item.WriteBytes
	return planInput{label: name, rows: item.Rows, bytes: item.WriteBytes}
}

type WorkEstimate struct {
	Expected           Plan     `json:"expected"`
	ObservedTasks      int      `json:"observed_tasks"`
	ObservedPages      int      `json:"observed_pages"`
	ObservedStageBytes int64    `json:"observed_stage_bytes"`
	ObservedPageBytes  int64    `json:"observed_page_bytes"`
	Next               string   `json:"next,omitempty"`
	Disagreements      []string `json:"disagreements"`
}

func ComparePlan(plan Plan, build publish.Build) (WorkEstimate, error) {
	if plan.Build == 0 || plan.Build != build.ID || plan.Lane != build.Lane ||
		plan.Route != build.Route || plan.Parent != build.Parent || plan.Epoch != build.Epoch {
		return WorkEstimate{}, errors.New("observed task differs from planned build")
	}
	out := WorkEstimate{Expected: plan, Disagreements: make([]string, 0)}
	for i, stage := range build.Stages {
		if stage.Index != i {
			out.Disagreements = append(out.Disagreements, fmt.Sprintf("unexpected stage index %d", stage.Index))
		}
		if i < len(plan.Tasks) {
			expected := plan.Tasks[i]
			out.ObservedTasks++
			out.ObservedStageBytes += stage.ReadBytes
			if expected.Name != stage.Name || expected.Rows != stage.Output.Bounds.Count ||
				expected.ReadBytes != stage.ReadBytes || expected.WriteBytes != stage.Output.Bytes {
				out.Disagreements = append(out.Disagreements, fmt.Sprintf("stage %s differs from plan", stage.Name))
			}
			continue
		}
		page := i - len(plan.Tasks)
		out.ObservedPages++
		out.ObservedPageBytes += stage.Output.Bytes
		if stage.Name != fmt.Sprintf("page-%d", page) || int64(page) >= plan.PageCount {
			out.Disagreements = append(out.Disagreements, fmt.Sprintf("unexpected page stage %s", stage.Name))
		}
	}
	switch {
	case build.Phase != publish.Ready && build.Phase != publish.Published &&
		out.ObservedTasks < len(plan.Tasks):
		out.Next = plan.Tasks[out.ObservedTasks].Name
	case build.Phase != publish.Ready && build.Phase != publish.Published &&
		int64(out.ObservedPages) < plan.PageCount:
		out.Next = fmt.Sprintf("page-%d", out.ObservedPages)
	case build.Phase == publish.Ready || build.Phase == publish.Published:
		if out.ObservedTasks != len(plan.Tasks) || out.ObservedStageBytes != plan.StageReadBytes ||
			int64(out.ObservedPages) != plan.PageCount || out.ObservedPageBytes != plan.PageBytes {
			out.Disagreements = append(out.Disagreements, "completed stage totals differ")
		}
	}
	return out, nil
}
