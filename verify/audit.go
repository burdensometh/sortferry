package verify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"

	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/stableorder"
)

type Auditor struct {
	Store   *publish.Store
	Objects runwriter.Objects
}

type Finding struct {
	Code   string `json:"code"`
	Object string `json:"object,omitempty"`
	Detail string `json:"detail"`
}

type Report struct {
	Lane           string    `json:"lane"`
	Generation     int64     `json:"generation"`
	Build          int64     `json:"build"`
	ExpectedRows   int64     `json:"expected_rows"`
	CheckedRows    int64     `json:"checked_rows"`
	CheckedBytes   int64     `json:"checked_bytes"`
	ExpectedLeaves []int64   `json:"expected_leaves"`
	SeenLeaves     []int64   `json:"seen_leaves"`
	MissingLeaves  []int64   `json:"missing_leaves"`
	Pages          int       `json:"pages"`
	Healthy        bool      `json:"healthy"`
	Findings       []Finding `json:"findings"`
}

func (a Auditor) Generation(ctx context.Context, lane string, id int64) (Report, error) {
	gen, err := a.Store.GenerationForLane(ctx, lane, id)
	if err != nil {
		return Report{}, err
	}
	return a.inspect(ctx, gen), nil
}

func (a Auditor) inspect(ctx context.Context, gen publish.Generation) Report {
	result := Report{
		Lane: gen.Lane, Generation: gen.ID, Build: gen.Build, ExpectedRows: gen.ExpectedRows,
		ExpectedLeaves: gen.Leaves, Pages: len(gen.Pages), Findings: make([]Finding, 0),
	}
	seen := make(map[int64]bool)
	lastKey := ""
	for _, page := range gen.Pages {
		if err := ctx.Err(); err != nil {
			result.add("interrupted", page.ID, err.Error())
			break
		}
		got, n, err := CheckObject(ctx, a.Objects, page, func(row stableorder.Record) error {
			if lastKey != "" && row.Key < lastKey {
				return fmt.Errorf("key %q follows %q", row.Key, lastKey)
			}
			lastKey = row.Key
			seen[row.Origin.Leaf] = true
			return nil
		})
		result.CheckedBytes += n
		result.CheckedRows += got.Count
		switch {
		case errors.Is(err, runwriter.ErrMissing):
			result.add("missing-object", page.ID, err.Error())
		case err != nil:
			result.add("invalid-object", page.ID, err.Error())
		}
	}
	for id := range seen {
		result.SeenLeaves = append(result.SeenLeaves, id)
	}
	slices.Sort(result.SeenLeaves)
	result.MissingLeaves = publish.Difference(gen.Leaves, result.SeenLeaves)
	if len(result.MissingLeaves) != 0 {
		result.add("missing-source", "", fmt.Sprintf("%v", result.MissingLeaves))
	}
	extra := publish.Difference(result.SeenLeaves, gen.Leaves)
	if len(extra) != 0 {
		result.add("extra-source", "", fmt.Sprintf("%v", extra))
	}
	if result.CheckedRows != gen.ExpectedRows {
		result.add("row-count", "", fmt.Sprintf("checked %d expected %d", result.CheckedRows, gen.ExpectedRows))
	}
	result.Healthy = len(result.Findings) == 0
	return result
}

func (r *Report) add(code, object, detail string) {
	r.Findings = append(r.Findings, Finding{Code: code, Object: object, Detail: detail})
}

func CheckObject(ctx context.Context, objects runwriter.Objects, desc runwriter.Descriptor, visit func(stableorder.Record) error) (stableorder.Bounds, int64, error) {
	body, err := objects.Open(ctx, desc.ID)
	if err != nil {
		return stableorder.Bounds{}, 0, err
	}
	defer body.Close()
	sum := sha256.New()
	dec, err := stableorder.NewDecoder(io.TeeReader(body, sum))
	if err != nil {
		return stableorder.Bounds{}, 0, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return dec.Bounds(), dec.Bytes(), err
		}
		row, err := dec.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return dec.Bounds(), dec.Bytes(), err
		}
		if visit != nil {
			if err := visit(row); err != nil {
				return dec.Bounds(), dec.Bytes(), err
			}
		}
	}
	bounds, n := dec.Bounds(), dec.Bytes()
	if bounds != desc.Bounds || n != desc.Bytes {
		return bounds, n, errors.New("physical bounds or length differs from receipt")
	}
	if hex.EncodeToString(sum.Sum(nil)) != desc.ID {
		return bounds, n, errors.New("physical content digest differs from receipt")
	}
	return bounds, n, nil
}
