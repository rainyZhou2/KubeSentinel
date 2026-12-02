package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/go-logr/logr"
	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	"github.com/rainyZhou2/KubeOperator/internal/controller"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	"github.com/rainyZhou2/KubeOperator/plugins/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	kubeclient "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

type workerOptions struct {
	action         action.Config
	healthAddress  string
	prometheusURL  string
	runbookActions bool
}

func main() {
	ctrl.SetLogger(logr.FromSlogHandler(slog.NewJSONHandler(os.Stderr, nil)))
	options, err := parseOptions(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err == nil {
		err = run(options)
	}
	if err != nil {
		ctrl.Log.Error(err, "Scale worker stopped")
		os.Exit(1)
	}
}

func parseOptions(args []string) (workerOptions, error) {
	flags := flag.NewFlagSet("scale-worker", flag.ContinueOnError)
	var options workerOptions
	config := &options.action
	flags.StringVar(&config.Namespace, "namespace", "", "Namespace containing approved targets")
	flags.StringVar(&config.ClusterID, "cluster-id", "", "Stable cluster identity")
	flags.StringVar(&options.healthAddress, "health-bind-address", ":8081", "Health probe bind address or 0 to disable")
	flags.StringVar(&options.prometheusURL, "prometheus-url", "", "Trusted Prometheus base URL for optional business verification")
	flags.BoolVar(&options.runbookActions, "runbook-actions", false, "Accept requests bound to an active authorized Runbook")
	flags.Func("target", "Explicit allowed Deployment name (repeatable)", func(name string) error {
		if len(config.Targets) == 32 || len(validation.IsDNS1123Subdomain(name)) != 0 || slices.Contains(config.Targets, name) {
			return errors.New("target must be a unique Deployment name and at most 32 targets are allowed")
		}
		config.Targets = append(config.Targets, name)
		return nil
	})
	flags.Func("rollback-target", "Explicit permitted Deployment for rollback (repeatable)", func(name string) error {
		if len(config.RollbackTargets) == 32 || len(validation.IsDNS1123Subdomain(name)) != 0 || slices.Contains(config.RollbackTargets, name) {
			return errors.New("rollback target must be a unique Deployment name and at most 32 are allowed")
		}
		config.RollbackTargets = append(config.RollbackTargets, name)
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return workerOptions{}, err
	}
	if flags.NArg() != 0 || len(validation.IsDNS1123Label(config.Namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(config.ClusterID)) != 0 || len(config.Targets) == 0 {
		return workerOptions{}, errors.New("provide an explicit namespace, cluster ID and at least one target")
	}
	for _, target := range config.RollbackTargets {
		if !slices.Contains(config.Targets, target) {
			return workerOptions{}, errors.New("rollback targets must also be configured worker targets")
		}
	}
	return options, nil
}

func run(options workerOptions) error {
	config := options.action
	kube, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("load Kubernetes configuration: %w", err)
	}
	kube.QPS, kube.Burst = 10, 20
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, autoscalingv2.AddToScheme, api.AddActionToScheme} {
		if err := register(scheme); err != nil {
			return fmt.Errorf("register scale worker API: %w", err)
		}
	}
	if options.runbookActions {
		if err := api.AddRunbookToScheme(scheme); err != nil {
			return fmt.Errorf("register Runbook authorization API: %w", err)
		}
	}
	manager, err := ctrl.NewManager(kube, ctrl.Options{
		Scheme: scheme,
		Cache: cache.Options{
			DefaultNamespaces:           map[string]cache.Config{config.Namespace: {}},
			ReaderFailOnMissingInformer: true,
			DefaultTransform:            compactActionRequest,
		},
		Metrics:                metricsserver.Options{BindAddress: "127.0.0.1:8080"},
		HealthProbeBindAddress: options.healthAddress,
	})
	if err != nil {
		return fmt.Errorf("create scale worker manager: %w", err)
	}

	workloadConfig := rest.CopyConfig(kube)
	workloadConfig.Timeout = 5 * time.Second
	workloadHTTP, err := rest.HTTPClientFor(workloadConfig)
	if err != nil {
		return fmt.Errorf("configure scale workload transport: %w", err)
	}
	workloadHTTP.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	workloads, err := kubeclient.NewForConfigAndClient(workloadConfig, workloadHTTP)
	if err != nil {
		return fmt.Errorf("create scale workload client: %w", err)
	}
	store := kubernetes.ActionStore{Reader: manager.GetAPIReader(), Writer: manager.GetClient()}
	clients := action.Clients{Scale: kubernetes.NewScaleTarget(workloads, manager.GetAPIReader())}
	if options.runbookActions {
		clients.Runbooks = kubernetes.RunbookStore{Reader: manager.GetAPIReader()}
	}
	if len(config.RollbackTargets) > 0 {
		clients.Rollback = kubernetes.NewRollbackTarget(workloads, manager.GetAPIReader())
	}
	if options.prometheusURL != "" {
		source, err := prometheus.New(options.prometheusURL)
		if err != nil {
			return fmt.Errorf("configure business SLI source: %w", err)
		}
		clients.BusinessSLI = source
	}
	service := action.New(config, store, clients, time.Now)
	if err := controller.RegisterScaleWorker(manager, service); err != nil {
		return fmt.Errorf("register scale worker: %w", err)
	}
	if err := metrics.Registry.Register(newActionMetrics(manager.GetCache(), config.Namespace)); err != nil {
		return fmt.Errorf("register scale worker metrics: %w", err)
	}
	if err := manager.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return err
	}
	if err := manager.AddReadyzCheck("action-request-cache", func(request *http.Request) error {
		for _, object := range []client.Object{&api.ActionRequest{}, &api.ActionResolution{}} {
			informer, err := manager.GetCache().GetInformer(request.Context(), object, cache.BlockUntilSynced(false))
			if err != nil {
				return err
			}
			if !informer.HasSynced() {
				return errors.New("action cache is syncing")
			}
		}
		for _, kind := range []string{"ActionApproval", "ScalePolicy", "ScaleClaim"} {
			if _, err := manager.GetRESTMapper().RESTMapping(api.GroupVersion.WithKind(kind).GroupKind(), api.GroupVersion.Version); err != nil {
				return fmt.Errorf("discover %s API: %w", kind, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	return manager.Start(ctrl.SetupSignalHandler())
}

func compactActionRequest(object any) (any, error) {
	switch item := object.(type) {
	case *api.ActionRequest:
		item.ObjectMeta = eventMetadata(item.ObjectMeta)
		item.Spec = api.ActionRequestSpec{}
		item.Status = api.ActionRequestStatus{
			Phase: item.Status.Phase, ResourceVerification: item.Status.ResourceVerification,
			BusinessVerification: item.Status.BusinessVerification, Resolution: item.Status.Resolution,
		}
	case *api.ActionResolution:
		item.ObjectMeta = eventMetadata(item.ObjectMeta)
		item.Spec = api.ActionResolutionSpec{}
	}
	return object, nil
}

func eventMetadata(metadata metav1.ObjectMeta) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name: metadata.Name, Namespace: metadata.Namespace, UID: metadata.UID,
		ResourceVersion: metadata.ResourceVersion, Generation: metadata.Generation,
	}
}
