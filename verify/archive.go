package verify

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"sortferry/stableorder"
)

const (
	bundleManifest    = "sortferry-manifest.json"
	maxBundleManifest = 64 << 20
)

type BundleResult struct {
	Generation int64    `json:"generation"`
	Lane       string   `json:"lane"`
	Leaves     int      `json:"leaves"`
	Pages      int      `json:"pages"`
	Objects    int      `json:"objects"`
	Bytes      int64    `json:"bytes"`
	Restored   []string `json:"restored,omitempty"`
	Present    []string `json:"present,omitempty"`
}

func (a Auditor) SaveBundle(ctx context.Context, bundle Bundle, path string) (BundleResult, error) {
	if err := bundle.Validate(); err != nil {
		return BundleResult{}, err
	}
	if path == "" {
		return BundleResult{}, errors.New("bundle output path is required")
	}
	parent := filepath.Dir(path)
	f, err := os.CreateTemp(parent, ".sortferry-bundle-")
	if err != nil {
		return BundleResult{}, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	r, err := a.writeBundle(ctx, bundle, f)
	if err != nil {
		return BundleResult{}, err
	}
	if err := f.Sync(); err != nil {
		return BundleResult{}, err
	}
	if err := f.Close(); err != nil {
		return BundleResult{}, err
	}
	if err := os.Link(f.Name(), path); err != nil {
		return BundleResult{}, err
	}
	dir, err := os.Open(parent)
	if err != nil {
		return BundleResult{}, err
	}
	defer dir.Close()
	return r, dir.Sync()
}

func (a Auditor) writeBundle(ctx context.Context, bundle Bundle, out io.Writer) (BundleResult, error) {
	writer := tar.NewWriter(out)
	raw, err := json.Marshal(bundle)
	if err != nil {
		return BundleResult{}, err
	}
	if len(raw) > maxBundleManifest {
		return BundleResult{}, errors.New("bundle manifest too large")
	}
	if err := writeEntry(writer, bundleManifest, int64(len(raw))); err != nil {
		return BundleResult{}, err
	}
	if _, err := writer.Write(raw); err != nil {
		return BundleResult{}, err
	}
	result := bundleResult(bundle)
	for _, object := range bundle.Objects {
		if err := writeEntry(writer, archiveObject(object.ID), object.Bytes); err != nil {
			return BundleResult{}, err
		}
		if err := a.copyBundleObject(ctx, writer, object); err != nil {
			return BundleResult{}, fmt.Errorf("save %s: %w", object.ID, err)
		}
		result.Bytes += object.Bytes
	}
	if err := writer.Close(); err != nil {
		return BundleResult{}, err
	}
	return result, nil
}

func writeEntry(writer *tar.Writer, name string, length int64) error {
	return writer.WriteHeader(&tar.Header{
		Name: name, Mode: 0640, Size: length, Typeflag: tar.TypeReg, Format: tar.FormatUSTAR,
	})
}

func archiveObject(id string) string { return "objects/" + id }

func (a Auditor) copyBundleObject(ctx context.Context, out io.Writer, object BundleObject) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	body, err := a.Objects.Open(ctx, object.ID)
	if err != nil {
		return err
	}
	defer body.Close()
	checked := io.TeeReader(body, out)
	return readBundleRun(ctx, checked, object)
}

func bundleResult(bundle Bundle) BundleResult {
	return BundleResult{Generation: bundle.Generation.ID, Lane: bundle.Generation.Lane,
		Leaves: len(bundle.Leaves), Pages: len(bundle.Generation.Pages), Objects: len(bundle.Objects)}
}

func ReadBundle(ctx context.Context, path string) (Bundle, BundleResult, error) {
	f, err := os.Open(path)
	if err != nil {
		return Bundle{}, BundleResult{}, err
	}
	defer f.Close()
	return walkBundle(ctx, f, nil)
}

func walkBundle(ctx context.Context, in io.Reader, visit func(BundleObject, io.Reader) error) (Bundle, BundleResult, error) {
	tarball := tar.NewReader(in)
	manifest, err := readBundleManifest(tarball)
	if err != nil {
		return Bundle{}, BundleResult{}, err
	}
	result := bundleResult(manifest)
	for _, obj := range manifest.Objects {
		if err := ctx.Err(); err != nil {
			return Bundle{}, BundleResult{}, err
		}
		if err := nextBundleEntry(tarball, obj); err != nil {
			return Bundle{}, BundleResult{}, err
		}
		if visit == nil {
			err = readBundleRun(ctx, tarball, obj)
		} else {
			err = visit(obj, tarball)
		}
		if err != nil {
			return Bundle{}, BundleResult{}, fmt.Errorf("verify %s: %w", obj.ID, err)
		}
		result.Bytes += obj.Bytes
	}
	if _, err := tarball.Next(); !errors.Is(err, io.EOF) {
		if err != nil {
			return Bundle{}, BundleResult{}, err
		}
		return Bundle{}, BundleResult{}, errors.New("unexpected extra bundle entry")
	}
	return manifest, result, nil
}

func readBundleManifest(tarball *tar.Reader) (Bundle, error) {
	first, err := tarball.Next()
	if err != nil {
		return Bundle{}, err
	}
	if first.Name != bundleManifest || first.Typeflag != tar.TypeReg ||
		first.Size < 1 || first.Size > maxBundleManifest {
		return Bundle{}, errors.New("invalid first bundle entry")
	}
	var manifest Bundle
	decoder := json.NewDecoder(tarball)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return Bundle{}, err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return Bundle{}, errors.New("extra bundle manifest data")
	}
	return manifest, manifest.Validate()
}

func nextBundleEntry(tarball *tar.Reader, obj BundleObject) error {
	header, err := tarball.Next()
	if err != nil {
		return fmt.Errorf("bundle missing object %s: %w", obj.ID, err)
	}
	if header.Typeflag != tar.TypeReg || header.Name != archiveObject(obj.ID) || header.Size != obj.Bytes {
		return fmt.Errorf("unexpected archive entry %s where %s was expected", header.Name, obj.ID)
	}
	return nil
}

func readBundleRun(ctx context.Context, in io.Reader, object BundleObject) error {
	sum := sha256.New()
	decoder, err := stableorder.NewDecoder(io.TeeReader(in, sum))
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := decoder.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	if decoder.Bytes() != object.Bytes || decoder.Bounds() != object.Bounds ||
		hex.EncodeToString(sum.Sum(nil)) != object.ID {
		return errors.New("archived run does not match its physical receipt")
	}
	return nil
}
