package verify

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"sortferry/runwriter"
)

func (a Auditor) RestoreBundle(ctx context.Context, path string) (BundleResult, error) {
	f, err := os.Open(path)
	if err != nil {
		return BundleResult{}, err
	}
	defer f.Close()
	original, verified, err := walkBundle(ctx, f, nil)
	if err != nil {
		return BundleResult{}, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return BundleResult{}, err
	}
	restored := make([]string, 0)
	present := make([]string, 0)
	restore := func(obj BundleObject, in io.Reader) error {
		stored, err := a.Objects.Stat(ctx, obj.ID)
		switch {
		case err == nil:
			if err := a.checkExistingBundleObject(ctx, stored, obj); err != nil {
				return err
			}
			if err := readBundleRun(ctx, in, obj); err != nil {
				return err
			}
			present = append(present, obj.ID)
			return nil
		case !errors.Is(err, runwriter.ErrMissing):
			return err
		}
		if err := a.restoreBundleObject(ctx, obj, in); err != nil {
			return err
		}
		restored = append(restored, obj.ID)
		return nil
	}
	upserted, update, err := walkBundle(ctx, f, restore)
	if err != nil {
		return BundleResult{}, err
	}
	if update.Bytes != verified.Bytes || upserted.Generation.ID != original.Generation.ID ||
		upserted.Generation.Lane != original.Generation.Lane {
		return BundleResult{}, errors.New("bundle changed while restoring")
	}
	update.Present = present
	update.Restored = restored
	return update, nil
}

func (a Auditor) checkExistingBundleObject(ctx context.Context, stored runwriter.Object, object BundleObject) error {
	if stored.Bytes != object.Bytes {
		return errors.New("stored object conflicts with bundle length")
	}
	_, _, err := CheckObject(ctx, a.Objects, object.Descriptor, nil)
	return err
}

func (a Auditor) restoreBundleObject(ctx context.Context, object BundleObject, input io.Reader) error {
	temp, err := os.CreateTemp("", "sortferry-restore-")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	defer temp.Close()
	if err := readBundleRun(ctx, io.TeeReader(input, temp), object); err != nil {
		return err
	}
	if _, err := temp.Seek(0, io.SeekStart); err != nil {
		return err
	}
	receipt, err := a.Objects.Put(ctx, temp)
	if err != nil {
		return err
	}
	if receipt != object.Object {
		return fmt.Errorf("restored object receipt does not match %s", object.ID)
	}
	return nil
}
