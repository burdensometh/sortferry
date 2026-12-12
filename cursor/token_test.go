package cursor

import (
	"strings"
	"testing"

	"sortferry/stableorder"
)

func TestPositionRoundTripAndSignature(t *testing.T) {
	codec, err := NewCodec("test-signing-key-012345")
	if err != nil {
		t.Fatal(err)
	}
	position := Position{Ticket: "tExample1", Page: 17, Offset: 9, Low: "c", High: "d"}
	encoded, err := codec.Encode(position)
	if err != nil {
		t.Fatal(err)
	}
	got, err := codec.Decode(encoded)
	if err != nil || got != position {
		t.Fatalf("got %+v, %v", got, err)
	}
	index := strings.IndexByte(encoded, '.') + 1
	bad := "A"
	if encoded[index] == 'A' {
		bad = "B"
	}
	if _, err := codec.Decode(encoded[:index] + bad + encoded[index+1:]); err == nil {
		t.Fatal("changed signature accepted")
	}
	if _, err := codec.Encode(Position{Ticket: "tExample1", Page: -1}); err == nil {
		t.Fatal("negative page accepted")
	}
}

func TestStreamContinuationRoundTrip(t *testing.T) {
	codec, err := NewCodec("test-signing-key-012345")
	if err != nil {
		t.Fatal(err)
	}
	mark := stableorder.Mark{Key: "b", Leaf: 3, Offset: 1}
	for _, mode := range []string{ModeFollow, ModeLate} {
		position := Position{Consumer: "exporter", Mode: mode, Last: &mark}
		encoded, err := codec.Encode(position)
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		got, err := codec.Decode(encoded)
		if err != nil || got.Mode != mode || got.Consumer != "exporter" || got.Last == nil || *got.Last != mark {
			t.Fatalf("%s: got %+v, %v", mode, got, err)
		}
	}
	if _, err := codec.Encode(Position{Consumer: "exporter", Mode: ModeFollow}); err == nil {
		t.Fatal("follow without a mark accepted")
	}
	if _, err := codec.Encode(Position{Ticket: "t1", Mode: ModePage, Last: &mark}); err == nil {
		t.Fatal("page token with a stream mark accepted")
	}
}
