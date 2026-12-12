package stableorder

import (
	"cmp"
	"math"
	"strings"
	"unicode/utf8"
)

// Mark identifies one logical position in the stable source order. The zero
// Mark sorts before every record and represents the start of a stream.
type Mark struct {
	Key    string `json:"key"`
	Leaf   int64  `json:"leaf"`
	Offset int32  `json:"offset"`
}

// MarkFor returns the stable position of a record.
func MarkFor(r Record) Mark {
	return Mark{Key: r.Key, Leaf: r.Origin.Leaf, Offset: r.Origin.Offset}
}

// CompareMark orders two marks the same way SourceOrder orders records.
func CompareMark(a, b Mark) int {
	if order := strings.Compare(a.Key, b.Key); order != 0 {
		return order
	}
	if order := cmp.Compare(a.Leaf, b.Leaf); order != 0 {
		return order
	}
	return cmp.Compare(a.Offset, b.Offset)
}

// AfterMark reports whether the record sorts strictly after the mark.
func AfterMark(r Record, mark Mark) bool {
	return CompareMark(MarkFor(r), mark) > 0
}

// Valid accepts the zero mark and any position a sealed record can have.
func (m Mark) Valid() bool {
	if m.Key == "" {
		return m.Leaf == 0 && m.Offset == 0
	}
	return len(m.Key) <= MaxKey && m.Leaf > 0 && m.Offset >= 0 &&
		utf8.ValidString(m.Key) && !strings.ContainsRune(m.Key, 0)
}

// IsZero reports whether the mark denotes the start of a stream.
func (m Mark) IsZero() bool { return m == Mark{} }

// KeyMark returns the saturated boundary for a key: it sorts after every
// record that shares the key, so confirming it means "everything up to and
// including this key has been consumed". Clients that only know the last key
// (not its leaf and offset) can confirm with it.
func KeyMark(key string) Mark {
	if key == "" {
		return Mark{}
	}
	return Mark{Key: key, Leaf: math.MaxInt64, Offset: math.MaxInt32}
}
