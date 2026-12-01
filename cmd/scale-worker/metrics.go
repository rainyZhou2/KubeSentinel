package main

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type actionMetrics struct {
	cache     client.Reader
	namespace string
	desc      *prometheus.Desc
}

func newActionMetrics(cache client.Reader, namespace string) *actionMetrics {
	return &actionMetrics{cache: cache, namespace: namespace, desc: prometheus.NewDesc(
		"kubeoperator_scale_blocking_requests", "Action requests awaiting a resolution grant after uncertainty or an unverified rollout.",
		[]string{"reason"}, nil)}
}

func (m *actionMetrics) Describe(output chan<- *prometheus.Desc) {
	output <- m.desc
}

func (m *actionMetrics) Collect(output chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var requests api.ActionRequestList
	if err := m.cache.List(ctx, &requests, client.InNamespace(m.namespace)); err != nil {
		output <- prometheus.NewInvalidMetric(m.desc, err)
		return
	}
	var unknown, notVerified float64
	for _, request := range requests.Items {
		switch {
		case request.Status.Phase == "Unknown" && request.Status.Resolution == nil:
			unknown++
		case request.Status.Phase == "Applied" && request.Status.ResourceVerification == "NotVerified" && request.Status.Resolution == nil:
			notVerified++
		}
	}
	output <- prometheus.MustNewConstMetric(m.desc, prometheus.GaugeValue, unknown, "unknown_outcome")
	output <- prometheus.MustNewConstMetric(m.desc, prometheus.GaugeValue, notVerified, "rollout_unverified")
}
