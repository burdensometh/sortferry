package verify

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"sortferry/publish"
	"sortferry/stableorder"
)

type ExportHeader struct {
	Kind       string        `json:"kind"`
	Lane       string        `json:"lane"`
	Generation int64         `json:"generation"`
	Route      publish.Route `json:"route"`
	Pages      int           `json:"pages"`
}

type ExportFooter struct {
	Kind  string `json:"kind"`
	Rows  int64  `json:"rows"`
	Bytes int64  `json:"bytes"`
}

func (a Auditor) Export(ctx context.Context, gen publish.Generation, dest io.Writer) error {
	buf := bufio.NewWriterSize(dest, 32<<10)
	enc := json.NewEncoder(buf)
	if err := enc.Encode(ExportHeader{Kind: "header", Lane: gen.Lane, Generation: gen.ID,
		Route: gen.Route, Pages: len(gen.Pages)}); err != nil {
		return err
	}
	var totals ExportFooter
	totals.Kind = "end"
	for i, page := range gen.Pages {
		bounds, bytes, err := CheckObject(ctx, a.Objects, page, func(r stableorder.Record) error {
			return enc.Encode(r)
		})
		if err != nil {
			return fmt.Errorf("read export page %d: %w", i, err)
		}
		totals.Rows += bounds.Count
		totals.Bytes += bytes
	}
	if totals.Rows != gen.ExpectedRows {
		return fmt.Errorf("export row count %d differs from %d", totals.Rows, gen.ExpectedRows)
	}
	if err := enc.Encode(totals); err != nil {
		return err
	}
	return buf.Flush()
}
