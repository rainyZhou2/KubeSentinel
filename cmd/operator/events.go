package main

import (
	"fmt"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/controller"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
	"github.com/rainyZhou2/KubeOperator/internal/runbook"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
)

func registerEventPipeline(manager ctrl.Manager, config options) error {
	store := kubernetes.EventStore{Reader: manager.GetAPIReader(), Writer: manager.GetClient(), PullEnabled: config.pullEvents}
	runbooks := kubernetes.RunbookStore{Reader: manager.GetAPIReader(), Writer: manager.GetClient()}
	var actions runbook.ActionStore
	if config.runbookActions {
		actions = runbooks
	}
	local := runbook.NewWithActions(config.namespace, config.clusterID, runbooks,
		kubernetes.RunbookTargetReader{Reader: manager.GetAPIReader()}, actions, time.Now)
	if err := controller.RegisterRunbook(manager, local); err != nil {
		return fmt.Errorf("register local runbooks: %w", err)
	}
	window := config.eventAckWindow
	if window == 0 {
		window = 30 * time.Second
	}
	delivery := eventing.New(config.namespace, config.clusterID, eventing.DeliveryConfig{
		AckWindow: window, RetryBase: 2 * time.Second, MaxAttempts: 8, Retention: 7 * 24 * time.Hour,
	}, store, local, time.Now)
	if err := controller.RegisterEvents(manager, config.namespace, config.clusterID, store, delivery); err != nil {
		return fmt.Errorf("register event pipeline: %w", err)
	}
	return nil
}
