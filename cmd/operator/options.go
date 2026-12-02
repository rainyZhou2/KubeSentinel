package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

type options struct {
	namespace           string
	clusterID           string
	healthAddr          string
	metricsAddr         string
	leaderElection      bool
	workers             int
	retention           time.Duration
	recheck             time.Duration
	unavailableFor      time.Duration
	pullEvents          bool
	eventAckWindow      time.Duration
	runbookActions      bool
	reportPrometheusURL string
}

func parseOptions(args []string) (options, error) {
	var config options
	flags := flag.NewFlagSet("operator", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.StringVar(&config.namespace, "watch-namespace", "", "Namespace to observe")
	flags.StringVar(&config.clusterID, "cluster-id", "", "Stable cluster identity")
	flags.StringVar(&config.healthAddr, "health-probe-bind-address", ":8081", "Health probe address")
	flags.StringVar(&config.metricsAddr, "metrics-bind-address", "0", "Metrics address, or 0 to disable")
	flags.BoolVar(&config.leaderElection, "leader-elect", true, "Coordinate observer replicas with a Lease")
	flags.IntVar(&config.workers, "workers", 2, "Maximum workers per controller")
	flags.DurationVar(&config.retention, "retention", 7*24*time.Hour, "Retention for resolved and closed Incidents")
	flags.DurationVar(&config.recheck, "recheck", time.Minute, "Incident recheck interval before jitter")
	flags.DurationVar(&config.unavailableFor, "unavailable-for", 30*time.Second, "Minimum sustained unavailability before opening an Incident")
	flags.BoolVar(&config.pullEvents, "event-pull-enabled", false, "Publish externally acknowledged pull deliveries")
	flags.DurationVar(&config.eventAckWindow, "event-ack-window", 30*time.Second, "Time to acknowledge a pull delivery before backoff")
	flags.BoolVar(&config.runbookActions, "runbook-actions", false, "Allow event-driven Runbooks to submit approval-gated actions")
	flags.StringVar(&config.reportPrometheusURL, "report-prometheus-url", "", "Trusted Prometheus base URL for namespace metric rules")
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	if flags.NArg() != 0 {
		return options{}, errors.New("unexpected positional arguments")
	}
	if problems := validation.IsDNS1123Label(config.namespace); len(problems) != 0 {
		return options{}, fmt.Errorf("invalid --watch-namespace: %s", strings.Join(problems, ", "))
	}
	if problems := validation.IsDNS1123Subdomain(config.clusterID); len(problems) != 0 {
		return options{}, fmt.Errorf("invalid --cluster-id: %s", strings.Join(problems, ", "))
	}
	if config.workers < 1 || config.workers > 16 {
		return options{}, errors.New("--workers must be between 1 and 16")
	}
	if config.retention < time.Minute || config.retention > 90*24*time.Hour {
		return options{}, errors.New("--retention must be between 1m and 2160h")
	}
	if config.recheck < 5*time.Second || config.recheck > time.Hour {
		return options{}, errors.New("--recheck must be between 5s and 1h")
	}
	if config.unavailableFor < time.Second || config.unavailableFor > 15*time.Minute || config.unavailableFor%time.Second != 0 {
		return options{}, errors.New("--unavailable-for must be a whole number of seconds between 1s and 15m")
	}
	if config.eventAckWindow < time.Second || config.eventAckWindow > 10*time.Minute || config.eventAckWindow%time.Second != 0 {
		return options{}, errors.New("--event-ack-window must be whole seconds between 1s and 10m")
	}
	return config, nil
}
