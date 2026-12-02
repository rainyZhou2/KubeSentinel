package query

import (
	"context"
	"errors"
	"net/http"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

type inventoryReader struct {
	client.Reader
}

func (r inventoryReader) List(ctx context.Context, target client.ObjectList, opts ...client.ListOption) error {
	options := (&client.ListOptions{}).ApplyOptions(opts)
	for {
		err := r.Reader.List(ctx, target, options)
		var size *http.MaxBytesError
		if options.Limit <= 1 || !errors.As(err, &size) {
			return err
		}
		options.Limit = max(1, options.Limit/2)
	}
}
