package runwriter

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRemoteObjectReopenAndInventory(t *testing.T) {
	ctx := context.Background()
	disk, err := OpenDisk(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(Handler(disk))
	defer server.Close()
	client, err := NewRemote(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	first, err := client.Put(ctx, strings.NewReader("durability"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Put(ctx, strings.NewReader("durability"))
	if err != nil || first != second {
		t.Fatalf("put replay %v %v", second, err)
	}
	entries, err := client.Inventory(ctx)
	if err != nil || len(entries) != 1 || entries[0].Object != first {
		t.Fatalf("inventory: %v %v", entries, err)
	}
	res, err := client.Open(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(res)
	res.Close()
	if err != nil || string(raw) != "durability" {
		t.Fatalf("unexpected blob %q %v", raw, err)
	}
	if err := client.Delete(ctx, first.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Stat(ctx, first.ID); !errors.Is(err, ErrMissing) {
		t.Fatalf("expected missing: %v", err)
	}
}
