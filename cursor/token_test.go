package cursor

import (
	"strings"
	"testing"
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
