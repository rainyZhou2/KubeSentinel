package kubernetes

import (
	"context"
	"errors"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const pageSize = 64

func scanPages[T any, L interface {
	*T
	client.ObjectList
	metav1.ListInterface
}, I any](
	ctx context.Context, reader client.Reader, namespace string, maxPages int,
	items func(L) []I, visit func(I),
) (complete bool, resourceVersion string, err error) {
	continuation := ""
	for page := range maxPages {
		list := L(new(T))
		if err := reader.List(ctx, list, client.InNamespace(namespace), client.Limit(pageSize), client.Continue(continuation)); err != nil {
			return false, resourceVersion, err
		}
		if page == 0 {
			resourceVersion = list.GetResourceVersion()
		} else if list.GetResourceVersion() != resourceVersion {
			return false, resourceVersion, errors.New("list resourceVersion changed between pages")
		}
		values := items(list)
		for _, item := range values[:min(len(values), pageSize)] {
			visit(item)
		}
		if len(values) > pageSize {
			return false, resourceVersion, nil
		}
		continuation = list.GetContinue()
		if continuation == "" {
			return true, resourceVersion, nil
		}
	}
	return false, resourceVersion, nil
}
