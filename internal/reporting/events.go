package reporting

import (
	"errors"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
)

func recordEvents(report *api.ReliabilityReport, now time.Time, complete bool) error {
	if report.UID == "" {
		return nil
	}
	faults, risks := report.Status.Faults, report.Status.Risks
	findings := make([]eventing.Finding, 0, len(faults)+len(risks))
	appendFindings := func(eventType string, signals []api.ScanFinding) {
		for _, signal := range signals {
			if signal.Code == detection.DeploymentAvailabilityRule {
				continue
			}
			version := "v1"
			if signal.Target.Kind == "Deployment" {
				version = "apps/v1"
			}
			target := api.TargetRef{Tenant: report.Namespace, ClusterID: report.Spec.ClusterID, APIVersion: version, Kind: signal.Target.Kind, Namespace: report.Namespace, Name: signal.Target.Name, UID: signal.Target.UID}
			findings = append(findings, eventing.Finding{Type: eventType, Rule: signal.Code, Version: report.Status.RuleVersion, Target: target, ObservedAt: now})
		}
	}
	appendFindings(api.FaultDetected, faults)
	appendFindings(api.RiskDetected, risks)
	origin := api.EventOrigin{Kind: "ReliabilityReport", Name: report.Name, UID: report.UID}
	baselineErr := eventing.RecordFindings(&report.Status.Outbox, origin, findings, complete)
	var metrics []eventing.Finding
	for _, assessment := range report.Status.MetricAssessments {
		if assessment.ActiveSince == nil || assessment.Target == nil {
			continue
		}
		resource := assessment.Target
		eventType, version := api.RiskDetected, "v1"
		if resource.Kind == "Deployment" {
			eventType, version = api.FaultDetected, "apps/v1"
		}
		target := api.TargetRef{Tenant: report.Namespace, ClusterID: report.Spec.ClusterID, APIVersion: version,
			Kind: resource.Kind, Namespace: report.Namespace, Name: resource.Name, UID: resource.UID}
		metrics = append(metrics, eventing.Finding{Type: eventType, Rule: "metric." + assessment.Name,
			Version: assessment.Version, Target: target, ObservedAt: assessment.ActiveSince.Time})
	}
	journal := api.Outbox{Sequence: report.Status.Outbox.Sequence, Pending: report.Status.Outbox.Pending, Active: report.Status.MetricEventKeys}
	metricsErr := eventing.RecordFindings(&journal, origin, metrics, true)
	report.Status.Outbox.Sequence, report.Status.Outbox.Pending = journal.Sequence, journal.Pending
	report.Status.MetricEventKeys = journal.Active
	return errors.Join(baselineErr, metricsErr)
}
