package kubernetes

import (
	"context"
	stderrors "errors"
	"testing"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestIncidentStoreIsIdempotentAndUsesStatusCAS(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.Incident{}).Build()
	store := IncidentStore{Reader: client, Writer: client}
	record := &api.Incident{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "inc-test"},
		Spec:       api.IncidentSpec{Target: api.TargetRef{UID: "original"}, Rule: "deployment.availability"},
	}
	for range 2 {
		if err := store.Ensure(ctx, record.DeepCopy()); err != nil {
			t.Fatal(err)
		}
	}

	collision := record.DeepCopy()
	collision.Spec.Target.UID = "replacement"
	if err := store.Ensure(ctx, collision); err == nil {
		t.Fatal("accepted a collision")
	}

	first, err := store.Get(ctx, "prod", record.Name)
	if err != nil || first == nil {
		t.Fatalf("read record: %#v, %v", first, err)
	}
	stale := first.DeepCopy()
	first.Status.Phase = api.IncidentOpen
	if err := store.UpdateStatus(ctx, first); err != nil {
		t.Fatal(err)
	}
	stale.Status.Phase = api.IncidentResolved
	if err := store.UpdateStatus(ctx, stale); !errors.IsConflict(err) {
		t.Fatalf("stale status update: %v", err)
	}
}

func TestEnsureRecoversAfterCreateResponseIsLost(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	networkErr := stderrors.New("lost create response")
	creates := 0
	kube := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, underlying client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			creates++
			if err := underlying.Create(ctx, obj, opts...); err != nil {
				return err
			}
			return networkErr
		},
	}).Build()
	store := IncidentStore{Reader: kube, Writer: kube}
	record := &api.Incident{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "inc-test"},
		Spec:       api.IncidentSpec{Target: api.TargetRef{UID: "original"}, Rule: "deployment.availability"},
	}
	if err := store.Ensure(ctx, record.DeepCopy()); !stderrors.Is(err, networkErr) {
		t.Fatalf("expected interrupted response: %v", err)
	}
	if err := store.Ensure(ctx, record.DeepCopy()); err != nil || creates != 1 {
		t.Fatalf("retry attempted %d creates and returned %v", creates, err)
	}
}
