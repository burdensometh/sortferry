package stableorder

import (
	"container/heap"
	"context"
	"errors"
	"io"
)

type Stream interface {
	Read() (Record, error)
}

type mergeItem struct {
	record Record
	index  int
}

type streamHeap []mergeItem

func (h streamHeap) Len() int { return len(h) }

func (h streamHeap) Less(i, j int) bool {
	if order := KeyOrder(h[i].record, h[j].record); order != 0 {
		return order < 0
	}
	return h[i].index < h[j].index
}

func (h streamHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *streamHeap) Push(x any) {
	*h = append(*h, x.(mergeItem))
}

func (h *streamHeap) Pop() any {
	items := *h
	last := len(items) - 1
	x := items[last]
	items[last] = mergeItem{}
	*h = items[:last]
	return x
}

func Merge(ctx context.Context, sources []Stream, consume func(Record) error) error {
	items := make(streamHeap, 0, len(sources))
	for i, stream := range sources {
		row, err := stream.Read()
		if errors.Is(err, io.EOF) {
			continue
		}
		if err != nil {
			return err
		}
		items = append(items, mergeItem{record: row, index: i})
	}
	heap.Init(&items)
	for items.Len() != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		top := heap.Pop(&items).(mergeItem)
		if err := consume(top.record); err != nil {
			return err
		}
		row, err := sources[top.index].Read()
		if errors.Is(err, io.EOF) {
			continue
		}
		if err != nil {
			return err
		}
		heap.Push(&items, mergeItem{record: row, index: top.index})
	}
	return nil
}
