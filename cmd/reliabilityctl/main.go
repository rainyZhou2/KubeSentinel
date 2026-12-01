package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strings"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	"github.com/rainyZhou2/KubeOperator/internal/topology"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type topologyResult struct {
	Topology topology.Graph       `json:"topology"`
	Faults   []observation.Signal `json:"faults,omitempty"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, output, stderr io.Writer) error {
	if len(args) > 0 && args[0] == "events" {
		return runEvents(ctx, args[1:], output, stderr)
	}
	if len(args) > 0 && args[0] == "action" {
		return runActions(args[1:], os.Stdin, output, stderr)
	}
	if len(args) == 0 || args[0] != "topology" {
		return errors.New("usage: reliabilityctl {topology|events|action} [options]")
	}
	flags := flag.NewFlagSet("topology", flag.ContinueOnError)
	flags.SetOutput(stderr)
	clusterID := flags.String("cluster-id", "", "Stable cluster identity")
	namespaces := flags.String("namespace", "", "Up to eight explicit namespaces separated by commas")
	kubeconfig := flags.String("kubeconfig", "", "Kubeconfig path")
	kubeContext := flags.String("context", "", "Kubeconfig context")
	external := flags.Bool("cluster-references", false, "Resolve referenced Node and PersistentVolume objects using the caller's RBAC")
	timeout := flags.Duration("timeout", 30*time.Second, "Total query timeout")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || len(validation.IsDNS1123Subdomain(*clusterID)) != 0 || *timeout < 5*time.Second || *timeout > 2*time.Minute {
		return errors.New("provide a valid cluster ID and a timeout between 5s and 2m")
	}
	scope, err := parseNamespaces(*namespaces)
	if err != nil {
		return err
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = *kubeconfig
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: *kubeContext}).ClientConfig()
	if err != nil {
		return fmt.Errorf("load Kubernetes identity: %w", err)
	}
	config.QPS, config.Burst, config.Timeout = 20, 30, 10*time.Second
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, batchv1.AddToScheme, corev1.AddToScheme, discoveryv1.AddToScheme} {
		if err := register(scheme); err != nil {
			return err
		}
	}
	kube, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	return query(ctx, kubernetes.InventoryReader{Reader: kube}, *clusterID, scope, *external, output)
}

func query(ctx context.Context, reader observation.InventoryReader, clusterID string, namespaces []string, external bool, output io.Writer) error {
	response := struct {
		APIVersion string           `json:"apiVersion"`
		Results    []topologyResult `json:"results"`
	}{APIVersion: "reliability.kubeoperator.io/v1alpha1", Results: make([]topologyResult, 0, len(namespaces))}
	var errs []error
	for _, namespace := range namespaces {
		inventory, err := reader.ReadInventory(ctx, clusterID, namespace, observation.InventoryOptions{Topology: true, ClusterReferences: external})
		errs = append(errs, err)
		response.Results = append(response.Results, topologyResult{
			Topology: topology.Build(inventory), Faults: detection.Baseline(inventory, inventory.ObservedAt, 30*time.Second),
		})
	}
	encoder := json.NewEncoder(output)
	encoder.SetIndent("", "  ")
	errs = append(errs, encoder.Encode(response))
	return errors.Join(errs...)
}

func parseNamespaces(value string) ([]string, error) {
	values := strings.Split(value, ",")
	if len(values) > 8 {
		return nil, errors.New("at most eight namespaces may be queried at once")
	}
	for _, namespace := range values {
		if len(validation.IsDNS1123Label(namespace)) != 0 {
			return nil, errors.New("every queried namespace must be explicit and valid")
		}
	}
	slices.Sort(values)
	return slices.Compact(values), nil
}
