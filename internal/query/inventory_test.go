package query

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type sizingTestReader struct {
	client.Reader
	sizes []int64
}

func (r *sizingTestReader) List(_ context.Context, target client.ObjectList, opts ...client.ListOption) error {
	options := (&client.ListOptions{}).ApplyOptions(opts)
	if options.Namespace != "workloads" || options.Continue != "same-cursor" {
		return fmt.Errorf("changed list options: %+v", options)
	}
	r.sizes = append(r.sizes, options.Limit)
	if options.Limit > 8 {
		return fmt.Errorf("read Kubernetes body: %w", &http.MaxBytesError{Limit: 8 << 20})
	}
	target.(*appsv1.DeploymentList).Continue = "next-cursor"
	return nil
}

func TestInventorySmallerPagesKeepNamespaceAndCursor(t *testing.T) {
	base := new(sizingTestReader)
	wrapped := inventoryReader{Reader: base}
	var rows appsv1.DeploymentList
	if err := wrapped.List(t.Context(), &rows, client.InNamespace("workloads"), client.Limit(64), client.Continue("same-cursor")); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(base.sizes, []int64{64, 32, 16, 8}) || rows.Continue != "next-cursor" {
		t.Fatalf("attempted limits = %v, next cursor = %q", base.sizes, rows.Continue)
	}
}
