package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func runEvents(ctx context.Context, args []string, output, stderr io.Writer) error {
	if len(args) == 0 || args[0] != "ack" {
		return errors.New("usage: reliabilityctl events ack --namespace NS --delivery DELIVERY")
	}
	flags := flag.NewFlagSet("events ack", flag.ContinueOnError)
	flags.SetOutput(stderr)
	namespace := flags.String("namespace", "", "Authorized delivery namespace")
	name := flags.String("delivery", "", "Pull delivery object name")
	kubeconfig := flags.String("kubeconfig", "", "Kubeconfig path")
	kubeContext := flags.String("context", "", "Kubeconfig context")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || len(validation.IsDNS1123Label(*namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(*name)) != 0 || !strings.HasSuffix(*name, "-pull") {
		return errors.New("provide an explicit namespace and pull delivery name")
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = *kubeconfig
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: *kubeContext}).ClientConfig()
	if err != nil {
		return fmt.Errorf("load Kubernetes identity: %w", err)
	}
	config.Timeout = 10 * time.Second
	scheme := runtime.NewScheme()
	if err := api.AddEventToScheme(scheme); err != nil {
		return err
	}
	kube, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	receipt, err := acknowledge(ctx, kube, *namespace, *name)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(receipt)
}

func acknowledge(ctx context.Context, kube client.Client, namespace, name string) (*api.EventReceipt, error) {
	store := kubernetes.EventStore{Reader: kube}
	delivery, err := store.GetDelivery(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	if delivery == nil || delivery.UID == "" || !delivery.DeletionTimestamp.IsZero() ||
		delivery.Spec.Stream != api.PullStream || name != eventing.DeliveryName(delivery.Spec.EventID, api.PullStream) || delivery.Status.Attempts == 0 {
		return nil, errors.New("no published pull delivery matches the request")
	}
	prior, err := store.GetReceipt(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	if prior != nil {
		if !eventing.ValidReceipt(prior, delivery) {
			return nil, errors.New("existing receipt does not match the delivery UID and event ID")
		}
		return prior, nil
	}
	receipt := &api.EventReceipt{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: api.GroupVersion.String(), Kind: "EventDelivery", Name: name, UID: delivery.UID}},
		},
		Spec: api.EventReceiptSpec{EventID: delivery.Spec.EventID, DeliveryUID: delivery.UID},
	}
	if err := kube.Create(ctx, receipt); err != nil {
		persisted, readErr := store.GetReceipt(ctx, namespace, name)
		if readErr == nil && eventing.ValidReceipt(persisted, delivery) {
			return persisted, nil
		}
		return nil, fmt.Errorf("persist delivery receipt: %w", errors.Join(err, readErr))
	}
	return receipt, nil
}
