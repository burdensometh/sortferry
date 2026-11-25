package stableorder

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"testing"
)

func TestEncodeReadAndRejectTruncatedTrailer(t *testing.T) {
	rows, err := FromInput(7, []Input{{Key: "a", Payload: "α", Quantity: -17}, {Key: "b", Payload: "beta", Quantity: 22}})
	if err != nil {
		t.Fatal(err)
	}
	var raw bytes.Buffer
	enc, err := NewEncoder(&raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if err := enc.Write(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadAll(bytes.NewReader(raw.Bytes()), 2)
	if err != nil || !slices.Equal(decoded, rows) {
		t.Fatalf("rows=%v error=%v", decoded, err)
	}
	if enc.Bytes() != int64(raw.Len()) || enc.Bounds() != (Bounds{First: "a", Last: "b", Count: 2}) {
		t.Fatalf("broken receipt: %d %+v", enc.Bytes(), enc.Bounds())
	}
	if _, err := ReadAll(bytes.NewReader(raw.Bytes()[:raw.Len()-1]), 2); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected truncated trailer, got %v", err)
	}
}

func TestRejectOutOfOrderPhysicalStream(t *testing.T) {
	var raw bytes.Buffer
	enc, err := NewEncoder(&raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.Write(Record{Key: "z", Origin: Origin{Leaf: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := enc.Write(Record{Key: "a", Origin: Origin{Leaf: 1, Offset: 1}}); err == nil {
		t.Fatal("out-of-order record accepted")
	}
}
