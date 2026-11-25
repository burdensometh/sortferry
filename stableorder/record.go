package stableorder

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	MaxKey     = 512
	MaxPayload = 64 << 10
	MaxRecords = 100000
)

type Record struct {
	Key      string `json:"key"`
	Payload  string `json:"payload"`
	Quantity int64  `json:"quantity"`
	Origin   Origin `json:"origin"`
}

type Origin struct {
	Leaf   int64 `json:"leaf"`
	Offset int32 `json:"offset"`
}

type Input struct {
	Key      string `json:"key"`
	Payload  string `json:"payload"`
	Quantity int64  `json:"quantity"`
}

type Bounds struct {
	First string `json:"first"`
	Last  string `json:"last"`
	Count int64  `json:"count"`
}

func (b *Bounds) Add(key string) {
	if b.Count == 0 {
		b.First = key
	}
	b.Last = key
	b.Count++
}

func (b Bounds) Intersects(low, high string) bool {
	return b.Count > 0 && (low == "" || b.Last >= low) && (high == "" || b.First < high)
}

func KeyOrder(a, b Record) int {
	return cmp.Compare(a.Key, b.Key)
}

func SourceOrder(a, b Record) int {
	if order := KeyOrder(a, b); order != 0 {
		return order
	}
	if order := cmp.Compare(a.Origin.Leaf, b.Origin.Leaf); order != 0 {
		return order
	}
	return cmp.Compare(a.Origin.Offset, b.Origin.Offset)
}

func Sorted(records []Record) bool {
	return slices.IsSortedFunc(records, KeyOrder)
}

func FromInput(leaf int64, input []Input) ([]Record, error) {
	if leaf <= 0 || len(input) == 0 || len(input) > MaxRecords {
		return nil, errors.New("invalid leaf or record count")
	}
	result := make([]Record, len(input))
	for i, entry := range input {
		record := Record{
			Key: entry.Key, Payload: entry.Payload, Quantity: entry.Quantity,
			Origin: Origin{Leaf: leaf, Offset: int32(i)},
		}
		if err := record.Validate(); err != nil {
			return nil, fmt.Errorf("record %d: %w", i, err)
		}
		result[i] = record
	}
	return result, nil
}

func (r Record) Validate() error {
	switch {
	case len(r.Key) == 0 || len(r.Key) > MaxKey:
		return errors.New("invalid key length")
	case !utf8.ValidString(r.Key) || strings.ContainsRune(r.Key, 0):
		return errors.New("invalid key text")
	case len(r.Payload) > MaxPayload || !utf8.ValidString(r.Payload):
		return errors.New("invalid payload")
	case r.Origin.Leaf <= 0 || r.Origin.Offset < 0:
		return errors.New("invalid source position")
	default:
		return nil
	}
}

func Contains(key, low, high string) bool {
	return (low == "" || key >= low) && (high == "" || key < high)
}
