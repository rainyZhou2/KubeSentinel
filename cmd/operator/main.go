package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/go-logr/logr"
	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/controller"
	"github.com/rainyZhou2/KubeOperator/internal/incident"
	"github.com/rainyZhou2/KubeOperator/internal/investigation"
	"github.com/rainyZhou2/KubeOperator/internal/metricrules"
	"github.com/rainyZhou2/KubeOperator/internal/reporting"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	"github.com/rainyZhou2/KubeOperator/plugins/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const leaseName = "kubeoperator-observer"

func main() {
	ctrl.SetLogger(logr.FromSlogHandler(slog.NewJSONHandler(os.Stderr, nil)))
	config, err := parseOptions(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err == nil {
		err = run(config)
	}
	if err != nil {
		ctrl.Log.Error(err, "Operator stopped")
		os.Exit(1)
	}
}

func run(config options) error {
	kube, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("load Kubernetes configuration: %w", err)
	}
	manager, err := newManager(kube, config, managerOptions(config))
	if err != nil {
		return err
	}
	return manager.Start(ctrl.SetupSignalHandler())
}

func newManager(kube *rest.Config, config options, managerConfig ctrl.Options) (ctrl.Manager, error) {
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register workloads: %w", err)
	}
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register coordination API: %w", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register Pod API: %w", err)
	}
	if err := api.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register reliability API: %w", err)
	}

	if err := api.AddEventToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register event API: %w", err)
	}
	if err := api.AddRunbookToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register Runbook API: %w", err)
	}
	if config.runbookActions {
		if err := api.AddActionToScheme(scheme); err != nil {
			return nil, fmt.Errorf("register Runbook action API: %w", err)
		}
	}

	kube = rest.CopyConfig(kube)
	kube.QPS, kube.Burst = 20, 30
	managerConfig.Scheme = scheme
	manager, err := ctrl.NewManager(kube, managerConfig)
	if err != nil {
		return nil, fmt.Errorf("create controller manager: %w", err)
	}
	store := kubernetes.IncidentStore{Reader: manager.GetAPIReader(), Writer: manager.GetClient()}
	service := incident.NewService(incident.Config{
		Namespace: config.namespace, ClusterID: config.clusterID, Recheck: config.recheck, Retention: config.retention, UnavailableFor: config.unavailableFor,
	}, kubernetes.DeploymentReader{Reader: manager.GetAPIReader()},
		store, time.Now)

	if err := controller.Register(manager, service, config.workers); err != nil {
		return nil, fmt.Errorf("register controllers: %w", err)
	}
	investigationConfig := rest.CopyConfig(kube)
	investigationConfig.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(4, 8)
	topologyReader, err := client.New(investigationConfig, client.Options{
		Scheme: scheme, Mapper: manager.GetRESTMapper(), HTTPClient: manager.GetHTTPClient(),
	})
	if err != nil {
		return nil, fmt.Errorf("create topology reader: %w", err)
	}
	investigator := investigation.NewService(config.namespace, config.clusterID, store,
		kubernetes.OwnershipCollector{Reader: topologyReader}, time.Now)
	if err := controller.RegisterInvestigation(manager, investigator); err != nil {
		return nil, fmt.Errorf("register Incident investigation controller: %w", err)
	}
	scanConfig := rest.CopyConfig(kube)
	scanConfig.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(12, 16)
	scanReader, err := client.New(scanConfig, client.Options{
		Scheme: scheme, Mapper: manager.GetRESTMapper(), HTTPClient: manager.GetHTTPClient(),
	})
	if err != nil {
		return nil, fmt.Errorf("create namespace inventory reader: %w", err)
	}
	report := reporting.New(config.namespace, config.clusterID, config.unavailableFor,
		kubernetes.ReportStore{Reader: manager.GetAPIReader(), Writer: manager.GetClient()},
		kubernetes.InventoryReader{Reader: scanReader}, time.Now)
	var metrics metricrules.Reader
	if config.reportPrometheusURL != "" {
		source, err := prometheus.New(config.reportPrometheusURL)
		if err != nil {
			return nil, fmt.Errorf("configure report Prometheus source: %w", err)
		}
		metrics = source
	}
	report.WithMetrics(metrics, kubernetes.MetricTargetReader{Reader: manager.GetAPIReader()})
	if err := controller.RegisterReport(manager, report); err != nil {
		return nil, fmt.Errorf("register namespace report controller: %w", err)
	}
	if err := registerEventPipeline(manager, config); err != nil {
		return nil, err
	}
	if err := manager.AddHealthzCheck("process", healthz.Ping); err != nil {
		return nil, err
	}
	if err := manager.AddReadyzCheck("kubernetes", readiness(manager.GetAPIReader(), config.namespace, config.leaderElection)); err != nil {
		return nil, err
	}
	return manager, nil
}

func managerOptions(config options) ctrl.Options {
	shutdownTimeout := 15 * time.Second
	return ctrl.Options{
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{config.namespace: {}},
			ByObject: map[client.Object]cache.ByObject{
				&api.ReliabilityReport{}: {Field: fields.OneTermEqualSelector("metadata.name", api.NamespaceReportName)},
			},
			DefaultTransform:            cache.TransformStripManagedFields(),
			ReaderFailOnMissingInformer: true,
		},
		Metrics:                 metricsserver.Options{BindAddress: config.metricsAddr},
		HealthProbeBindAddress:  config.healthAddr,
		LeaderElection:          config.leaderElection,
		LeaderElectionID:        leaseName,
		LeaderElectionNamespace: config.namespace,
		GracefulShutdownTimeout: &shutdownTimeout,
	}
}
