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
)

func Transfer(ctx context.Context, objects Objects, action, id, name string) (Object, error) {
	if !ValidID(id) || name == "" {
		return Object{}, errors.New("transfer requires an object ID and local file")
	}
	switch action {
	case "copy-out":
		return copyOut(ctx, objects, id, name)
	case "copy-in":
		return copyIn(ctx, objects, id, name)
	default:
		return Object{}, errors.New("invalid transfer action")
	}
}

func copyOut(ctx context.Context, objects Objects, id, name string) (Object, error) {
	info, err := objects.Stat(ctx, id)
	if err != nil {
		return Object{}, err
	}
	body, err := objects.Open(ctx, id)
	if err != nil {
		return Object{}, err
	}
	defer body.Close()
	tmp, err := os.CreateTemp(filepath.Dir(name), ".transfer-")
	if err != nil {
		return Object{}, err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, hash), contextReader{ctx, body})
	if err != nil {
		return Object{}, err
	}
	if n != info.Bytes || hex.EncodeToString(hash.Sum(nil)) != id {
		return Object{}, errors.New("downloaded bytes failed verification")
	}
	if err := tmp.Sync(); err != nil {
		return Object{}, err
	}
	if err := tmp.Close(); err != nil {
		return Object{}, err
	}
	if err := os.Link(tmp.Name(), name); err != nil {
		return Object{}, err
	}
	if err := syncDirectory(filepath.Dir(name)); err != nil {
		return Object{}, err
	}
	return info, nil
}

func copyIn(ctx context.Context, objects Objects, id, name string) (Object, error) {
	file, err := os.Open(name)
	if err != nil {
		return Object{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return Object{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > MaxObjectBytes {
		return Object{}, errors.New("expected a regular file within object size limit")
	}
	hash := sha256.New()
	read := contextReader{ctx, io.LimitReader(file, MaxObjectBytes+1)}
	size, err := io.Copy(hash, read)
	if err != nil {
		return Object{}, err
	}
	if hex.EncodeToString(hash.Sum(nil)) != id || info.Size() != size {
		return Object{}, errors.New("local bytes do not match expected identity")
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return Object{}, err
	}
	receipt, err := objects.Put(ctx, file)
	if err != nil {
		return Object{}, err
	}
	if receipt.ID != id || receipt.Bytes != size {
		return Object{}, fmt.Errorf("service did not acknowledge %s", id)
	}
	return receipt, nil
}
