package runwriter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const MaxObjectBytes = 1 << 32

var ErrMissing = errors.New("object missing")

type Object struct {
	ID    string `json:"id"`
	Bytes int64  `json:"bytes"`
}

type StoredObject struct {
	Object
	Modified time.Time `json:"modified"`
}

type Objects interface {
	Put(context.Context, io.Reader) (Object, error)
	Open(context.Context, string) (io.ReadCloser, error)
	Stat(context.Context, string) (Object, error)
	Inventory(context.Context) ([]StoredObject, error)
	Delete(context.Context, string) error
}

type Disk struct {
	root string
}

func OpenDisk(root string) (*Disk, error) {
	for _, dir := range []string{"blobs", "incoming"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0750); err != nil {
			return nil, err
		}
	}
	return &Disk{root: root}, nil
}

func ValidID(id string) bool {
	if len(id) != sha256.Size*2 || strings.ToLower(id) != id {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func (d *Disk) path(id string) (string, error) {
	if !ValidID(id) {
		return "", errors.New("invalid object ID")
	}
	return filepath.Join(d.root, "blobs", id[:2], id[2:]), nil
}

func (d *Disk) Put(ctx context.Context, content io.Reader) (_ Object, err error) {
	tmp, err := os.CreateTemp(filepath.Join(d.root, "incoming"), "upload-")
	if err != nil {
		return Object{}, err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	sum := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, sum), io.LimitReader(contextReader{ctx, content}, MaxObjectBytes+1))
	if err != nil {
		return Object{}, err
	}
	if n > MaxObjectBytes {
		return Object{}, errors.New("object size exceeds limit")
	}
	id := hex.EncodeToString(sum.Sum(nil))
	path, err := d.path(id)
	if err != nil {
		return Object{}, err
	}
	if err := tmp.Sync(); err != nil {
		return Object{}, err
	}
	if err := tmp.Close(); err != nil {
		return Object{}, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return Object{}, err
	}
	if err := os.Link(tmp.Name(), path); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return Object{}, err
		}
		info, err := os.Stat(path)
		if err != nil {
			return Object{}, err
		}
		if info.Size() != n {
			return Object{}, fmt.Errorf("stored object %s has unexpected length", id)
		}
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return Object{}, err
	}
	if err := syncDirectory(filepath.Join(d.root, "blobs")); err != nil {
		return Object{}, err
	}
	return Object{ID: id, Bytes: n}, nil
}

func (d *Disk) Open(ctx context.Context, id string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := d.path(id)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrMissing
	}
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (d *Disk) Stat(ctx context.Context, id string) (Object, error) {
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	path, err := d.path(id)
	if err != nil {
		return Object{}, err
	}
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return Object{}, ErrMissing
	}
	if err != nil {
		return Object{}, err
	}
	return Object{ID: id, Bytes: info.Size()}, nil
}

func (d *Disk) Delete(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := d.path(id)
	if err != nil {
		return err
	}
	err = os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return ErrMissing
	}
	if err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func (d *Disk) Inventory(ctx context.Context) ([]StoredObject, error) {
	root := filepath.Join(d.root, "blobs")
	dirs, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	out := make([]StoredObject, 0)
	for _, dir := range dirs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !dir.IsDir() || len(dir.Name()) != 2 {
			continue
		}
		files, err := os.ReadDir(filepath.Join(root, dir.Name()))
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			id := dir.Name() + file.Name()
			if !ValidID(id) || !file.Type().IsRegular() {
				continue
			}
			info, err := file.Info()
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, err
			}
			out = append(out, StoredObject{Object: Object{ID: id, Bytes: info.Size()}, Modified: info.ModTime()})
		}
	}
	slices.SortFunc(out, func(a, b StoredObject) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}
