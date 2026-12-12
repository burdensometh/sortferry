package runwriter

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"sortferry/stableorder"
)

func writeBatch(t *testing.T, writer Writer, objects *Disk, leaf int64, inputs []stableorder.Input) (Descriptor, IO, []stableorder.Record) {
	t.Helper()
	ctx := context.Background()
	desc, metrics, err := writer.Write(ctx, leaf, inputs)
	if err != nil {
		t.Fatalf("write leaf %d: %v", leaf, err)
	}
	if metrics.Records != int64(len(inputs)) {
		t.Fatalf("leaf %d: receipt records %d, want %d", leaf, metrics.Records, len(inputs))
	}
	if metrics.OutputBytes <= 0 || desc.Bounds.Count != int64(len(inputs)) {
		t.Fatalf("leaf %d: bad descriptor %+v receipt %+v", leaf, desc, metrics)
	}
	body, err := objects.Open(ctx, desc.ID)
	if err != nil {
		t.Fatalf("open leaf %d object: %v", leaf, err)
	}
	defer body.Close()
	rows, err := stableorder.ReadAll(body, stableorder.MaxRecords)
	if err != nil {
		t.Fatalf("decode leaf %d object: %v", leaf, err)
	}
	if int64(len(rows)) != desc.Bounds.Count {
		t.Fatalf("leaf %d: decoded %d records, bounds say %d", leaf, len(rows), desc.Bounds.Count)
	}
	return desc, metrics, rows
}

func wantOrder(t *testing.T, leaf int64, inputs []stableorder.Input) []stableorder.Record {
	t.Helper()
	rows, err := stableorder.FromInput(leaf, inputs)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortStableFunc(rows, stableorder.KeyOrder)
	return rows
}

func tempBytes(metrics IO) int64 { return metrics.SpillWrite + metrics.SpillRead }

// Sorted batches and batches with one swapped adjacent pair must not churn
// temporary segments: their combined spill read+write bytes stay at or below
// half of what a reversed batch of the same size costs, while every batch is
// still stored as a complete, stably ordered, mergeable run.
func TestWriteReceiptsForOrderedAndReversedBatches(t *testing.T) {
	objects, err := OpenDisk(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	writer := Writer{Objects: objects, Scratch: t.TempDir(), ChunkRows: 8}

	for _, size := range []int{3, 40, 264} { // 1 chunk, 5 chunks, 33 chunks (two merge levels)
		t.Run(fmt.Sprintf("records-%d", size), func(t *testing.T) {
			keys := make([]string, size)
			for i := range keys {
				keys[i] = fmt.Sprintf("k%04d", i)
			}
			batch := func(order []string) []stableorder.Input {
				inputs := make([]stableorder.Input, len(order))
				for i, key := range order {
					inputs[i] = stableorder.Input{Key: key, Payload: fmt.Sprintf("payload-%s", key), Quantity: int64(i)}
				}
				return inputs
			}
			sortedKeys := slices.Clone(keys)
			swappedKeys := slices.Clone(keys)
			at := size / 2
			if size > writer.ChunkRows {
				at = writer.ChunkRows - 1 // straddle a chunk boundary
			}
			swappedKeys[at], swappedKeys[at+1] = swappedKeys[at+1], swappedKeys[at]
			reversedKeys := slices.Clone(keys)
			slices.Reverse(reversedKeys)

			sortedIn, swappedIn, reversedIn := batch(sortedKeys), batch(swappedKeys), batch(reversedKeys)
			_, sortedIO, sortedRows := writeBatch(t, writer, objects, 1, sortedIn)
			_, swappedIO, swappedRows := writeBatch(t, writer, objects, 2, swappedIn)
			_, reversedIO, reversedRows := writeBatch(t, writer, objects, 3, reversedIn)

			if !slices.Equal(sortedRows, wantOrder(t, 1, sortedIn)) {
				t.Fatal("sorted batch stored in wrong order")
			}
			if !slices.Equal(swappedRows, wantOrder(t, 2, swappedIn)) {
				t.Fatal("one-swap batch stored in wrong order")
			}
			if !slices.Equal(reversedRows, wantOrder(t, 3, reversedIn)) {
				t.Fatal("reversed batch not fully processed")
			}

			if reversedIO.SpillRead == 0 || reversedIO.SpillPasses == 0 {
				t.Fatalf("reversed batch receipt shows no merge: %+v", reversedIO)
			}
			for name, metrics := range map[string]IO{"sorted": sortedIO, "one-swap": swappedIO} {
				if metrics.SpillRead != 0 {
					t.Fatalf("%s batch re-read temporary segments: %+v", name, metrics)
				}
				if got, budget := tempBytes(metrics), tempBytes(reversedIO); 2*got > budget {
					t.Fatalf("%s batch temp bytes %d exceeds half of reversed batch %d", name, got, budget)
				}
			}
		})
	}
}

// A swapped adjacent pair is repaired in place regardless of where it sits in
// the batch, and the stored run keeps the stable order of equal keys.
func TestWriteOneSwapPositionsAndEqualKeys(t *testing.T) {
	objects, err := OpenDisk(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	writer := Writer{Objects: objects, Scratch: t.TempDir(), ChunkRows: 4}

	const size = 12
	base := make([]string, size)
	for i := range base {
		base[i] = fmt.Sprintf("k%02d", i)
	}
	for _, at := range []int{0, 1, 3, 4, 7, size - 2} {
		t.Run(fmt.Sprintf("swap-at-%d", at), func(t *testing.T) {
			keys := slices.Clone(base)
			keys[at], keys[at+1] = keys[at+1], keys[at]
			inputs := make([]stableorder.Input, size)
			for i, key := range keys {
				inputs[i] = stableorder.Input{Key: key, Payload: fmt.Sprintf("p-%d", i)}
			}
			_, metrics, rows := writeBatch(t, writer, objects, 9, inputs)
			if !slices.Equal(rows, wantOrder(t, 9, inputs)) {
				t.Fatalf("swap at %d stored in wrong order", at)
			}
			if metrics.SpillRead != 0 || metrics.SpillPasses != 0 {
				t.Fatalf("swap at %d still merged: %+v", at, metrics)
			}
		})
	}

	t.Run("equal-keys", func(t *testing.T) {
		// Duplicated keys around the swapped pair: equal-key groups must keep
		// their input (stable) order in the stored run.
		inputs := []stableorder.Input{
			{Key: "a", Payload: "a-0"}, {Key: "b", Payload: "b-1"},
			{Key: "a", Payload: "a-2"}, {Key: "b", Payload: "b-3"},
			{Key: "c", Payload: "c-4"},
		}
		_, metrics, rows := writeBatch(t, writer, objects, 10, inputs)
		if !slices.Equal(rows, wantOrder(t, 10, inputs)) {
			t.Fatalf("equal-key batch stored in wrong order: %+v", rows)
		}
		if metrics.SpillRead != 0 {
			t.Fatalf("equal-key one-swap batch re-read temporary segments: %+v", metrics)
		}
	})

	t.Run("equal-keys-already-sorted", func(t *testing.T) {
		inputs := []stableorder.Input{
			{Key: "a", Payload: "second"}, {Key: "a", Payload: "first"},
			{Key: "b", Payload: "third"},
		}
		_, metrics, rows := writeBatch(t, writer, objects, 11, inputs)
		if !slices.Equal(rows, wantOrder(t, 11, inputs)) {
			t.Fatalf("sorted equal-key batch stored in wrong order: %+v", rows)
		}
		if metrics.SpillRead != 0 || metrics.SpillPasses != 0 {
			t.Fatalf("sorted equal-key batch merged: %+v", metrics)
		}
	})
}

// Inputs that are neither sorted nor one swap away still go through the full
// chunked external sort and come out complete and stably ordered.
func TestWriteGeneralBatchesStillFullyProcessed(t *testing.T) {
	objects, err := OpenDisk(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	writer := Writer{Objects: objects, Scratch: t.TempDir(), ChunkRows: 4}

	inputs := []stableorder.Input{
		{Key: "m", Payload: "p0", Quantity: 5}, {Key: "a", Payload: "p1", Quantity: -2},
		{Key: "m", Payload: "p2", Quantity: 9}, {Key: "z", Payload: "p3"},
		{Key: "a", Payload: "p4", Quantity: 7}, {Key: "b", Payload: "p5", Quantity: -1},
	}
	desc, metrics, rows := writeBatch(t, writer, objects, 12, inputs)
	if !slices.Equal(rows, wantOrder(t, 12, inputs)) {
		t.Fatalf("general batch stored in wrong order: %+v", rows)
	}
	if desc.Bounds.First != "a" || desc.Bounds.Last != "z" {
		t.Fatalf("general batch bounds %+v", desc.Bounds)
	}
	if metrics.SpillRead == 0 || metrics.SpillPasses == 0 {
		t.Fatalf("general batch receipt shows no merge: %+v", metrics)
	}

	// A rotation is not one adjacent swap away from sorted.
	rotated := []stableorder.Input{
		{Key: "b"}, {Key: "c"}, {Key: "d"}, {Key: "a"},
	}
	_, rotatedIO, rotatedRows := writeBatch(t, writer, objects, 13, rotated)
	if !slices.Equal(rotatedRows, wantOrder(t, 13, rotated)) {
		t.Fatalf("rotated batch stored in wrong order: %+v", rotatedRows)
	}
	if rotatedIO.SpillRead == 0 {
		t.Fatalf("rotated batch unexpectedly took the direct path: %+v", rotatedIO)
	}
}
