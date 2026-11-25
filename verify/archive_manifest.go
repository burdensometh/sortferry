package verify

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"sortferry/publish"
	"sortferry/runwriter"
)

const archiveVersion = 1

type Bundle struct {
	Version    int                `json:"version"`
	Generation publish.Generation `json:"generation"`
	Leaves     []publish.Leaf     `json:"leaves"`
	Objects    []BundleObject     `json:"objects"`
}

type BundleObject struct {
	runwriter.Descriptor
	LeafRefs int `json:"leaf_refs"`
	PageRefs int `json:"page_refs"`
}

func (a Auditor) Bundle(ctx context.Context, lane string, id int64) (Bundle, error) {
	gen, err := a.Store.GenerationForLane(ctx, lane, id)
	if err != nil {
		return Bundle{}, err
	}
	leaves, err := a.Store.Leaves(ctx, lane, gen.Leaves)
	if err != nil {
		return Bundle{}, err
	}
	objects, err := bundleObjects(gen, leaves)
	if err != nil {
		return Bundle{}, err
	}
	bundle := Bundle{Version: archiveVersion, Generation: gen, Leaves: leaves, Objects: objects}
	return bundle, bundle.Validate()
}

func bundleObjects(gen publish.Generation, leaves []publish.Leaf) ([]BundleObject, error) {
	lookup := make(map[string]BundleObject)
	for _, leaf := range leaves {
		if err := addBundleObject(lookup, leaf.Run, true); err != nil {
			return nil, err
		}
	}
	for _, page := range gen.Pages {
		if err := addBundleObject(lookup, page, false); err != nil {
			return nil, err
		}
	}
	objects := make([]BundleObject, 0, len(lookup))
	for _, entry := range lookup {
		objects = append(objects, entry)
	}
	slices.SortFunc(objects, func(a, b BundleObject) int { return strings.Compare(a.ID, b.ID) })
	return objects, nil
}

func addBundleObject(lookup map[string]BundleObject, desc runwriter.Descriptor, leaf bool) error {
	if !runwriter.ValidID(desc.ID) || desc.Bytes <= 0 || desc.Bytes > runwriter.MaxObjectBytes ||
		desc.Bounds.Count < 1 || desc.Bounds.First == "" || desc.Bounds.First > desc.Bounds.Last {
		return errors.New("invalid bundle object descriptor")
	}
	entry, found := lookup[desc.ID]
	if found && entry.Descriptor != desc {
		return fmt.Errorf("different descriptors for object %s", desc.ID)
	}
	entry.Descriptor = desc
	if leaf {
		entry.LeafRefs++
	} else {
		entry.PageRefs++
	}
	lookup[desc.ID] = entry
	return nil
}

func (b Bundle) Validate() error {
	gen := b.Generation
	if b.Version != archiveVersion {
		return fmt.Errorf("unsupported bundle version %d", b.Version)
	}
	if !publish.ValidLabel(gen.Lane) || gen.ID <= 0 || gen.Build <= 0 || gen.Epoch < 1 || !gen.Route.Valid() {
		return errors.New("invalid bundle generation")
	}
	if len(b.Leaves) != len(gen.Leaves) {
		return errors.New("bundle leaf membership length mismatch")
	}
	var sourceRows, outputRows int64
	var previous int64
	for i, leaf := range b.Leaves {
		if leaf.ID != gen.Leaves[i] || leaf.ID <= previous || leaf.Lane != gen.Lane {
			return fmt.Errorf("bundle leaf membership differs at position %d", i)
		}
		var ok bool
		sourceRows, ok = checkedAdd(sourceRows, leaf.Run.Bounds.Count)
		if !ok {
			return errors.New("bundle source row count overflow")
		}
		previous = leaf.ID
	}
	last := ""
	for _, page := range gen.Pages {
		if last > page.Bounds.First {
			return errors.New("bundle page boundary out of order")
		}
		var ok bool
		outputRows, ok = checkedAdd(outputRows, page.Bounds.Count)
		if !ok {
			return errors.New("bundle export row count overflow")
		}
		last = page.Bounds.Last
	}
	if sourceRows != gen.ExpectedRows || outputRows != gen.ExpectedRows {
		return errors.New("bundle counts differ from generation")
	}
	expected, err := bundleObjects(gen, b.Leaves)
	if err != nil {
		return err
	}
	if !slices.Equal(expected, b.Objects) {
		return errors.New("bundle object index does not match leaf and page references")
	}
	return nil
}
