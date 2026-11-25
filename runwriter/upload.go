package runwriter

import (
	"context"
	"os"
)

func uploadTemp(ctx context.Context, objects Objects, path string) (Object, error) {
	defer os.Remove(path)
	f, err := os.Open(path)
	if err != nil {
		return Object{}, err
	}
	defer f.Close()
	return objects.Put(ctx, f)
}
