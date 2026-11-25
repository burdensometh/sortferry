package merge

import (
	"context"
	"errors"
	"fmt"
	"io"

	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/stableorder"
)

func (x *execution) cutPages(ctx context.Context, root runwriter.Descriptor, pageRows int) ([]runwriter.Descriptor, error) {
	if pageRows < 1 || pageRows > 2048 {
		return nil, errors.New("invalid page row budget")
	}
	input, err := x.writer.Objects.Open(ctx, root.ID)
	if err != nil {
		return nil, err
	}
	defer input.Close()
	dec, err := stableorder.NewDecoder(input)
	if err != nil {
		return nil, err
	}
	rows := make([]stableorder.Record, 0, pageRows)
	pages := make([]runwriter.Descriptor, 0)
	committedBytes := dec.Bytes()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row, err := dec.Read()
		atEnd := errors.Is(err, io.EOF)
		if err != nil && !atEnd {
			return nil, err
		}
		if !atEnd {
			rows = append(rows, row)
		}
		if len(rows) == pageRows || atEnd && len(rows) > 0 {
			page, err := x.writer.CopyRows(ctx, rows)
			if err != nil {
				return nil, err
			}
			bytes := dec.Bytes() - committedBytes
			stage := publish.Stage{
				Index: x.index, Name: fmt.Sprintf("page-%d", len(pages)),
				Inputs: 1, ReadBytes: bytes, Output: page,
			}
			if err := x.record(stage); err != nil {
				return nil, err
			}
			committedBytes = dec.Bytes()
			pages = append(pages, page)
			rows = rows[:0]
		}
		if atEnd {
			break
		}
	}
	if dec.Bounds() != root.Bounds {
		return nil, errors.New("physical root bounds differ from its receipt")
	}
	return pages, nil
}
