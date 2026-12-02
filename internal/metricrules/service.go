package metricrules

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const MaxRules = 4

type Reader interface {
	Traffic(context.Context, observation.Ref, time.Time, time.Time) ([]TrafficPoint, error)
	Capacity(context.Context, observation.Ref, time.Time, time.Time) ([]CapacityPoint, error)
}

type TargetReader interface {
	ResolveMetricTarget(context.Context, string, string, string) (observation.Ref, error)
}

func Validate(rules []api.MetricRule) error {
	if len(rules) > MaxRules {
		return fmt.Errorf("at most %d metric rules are allowed", MaxRules)
	}
	names := make(map[string]struct{}, len(rules))
	for _, rule := range rules {
		if len(rule.Name) > 32 || len(validation.IsDNS1123Label(rule.Name)) != 0 || rule.Version != "v1" ||
			len(validation.IsDNS1123Subdomain(rule.TargetName)) != 0 || (rule.SLO == nil) == (rule.Capacity == nil) {
			return errors.New("metric rules require a DNS label, version v1, a Deployment or PVC name, and exactly one rule type")
		}
		if _, exists := names[rule.Name]; exists {
			return fmt.Errorf("duplicate metric rule name %q", rule.Name)
		}
		names[rule.Name] = struct{}{}
		if slo := rule.SLO; slo != nil {
			if slo.ObjectiveBPS < 1 || slo.ObjectiveBPS > 9999 || slo.ShortSeconds < 60 ||
				slo.LongSeconds > 3600 || slo.LongSeconds <= slo.ShortSeconds ||
				slo.ShortSeconds%30 != 0 || slo.LongSeconds%30 != 0 || slo.MinRequests < 1 ||
				slo.ShortBurnMilli < 1 || slo.ShortBurnMilli > 10000000 || slo.LongBurnMilli < 1 || slo.LongBurnMilli > 10000000 {
				return fmt.Errorf("invalid SLO configuration for rule %q", rule.Name)
			}
		} else if capacity := rule.Capacity; capacity.LookbackMinutes < 15 || capacity.LookbackMinutes > 60 ||
			capacity.HorizonMinutes < 1 || capacity.HorizonMinutes > 1440 {
			return fmt.Errorf("invalid capacity configuration for rule %q", rule.Name)
		}
	}
	return nil
}

func Evaluate(ctx context.Context, reader Reader, targets TargetReader, namespace string, rules []api.MetricRule, previous []api.MetricAssessment, now time.Time) ([]api.MetricAssessment, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	results := make([]api.MetricAssessment, len(rules))
	failures := make([]error, len(rules))
	var group sync.WaitGroup
	for i, rule := range rules {
		group.Go(func() {
			assessment, uncertain, err := assess(ctx, reader, targets, namespace, rule, now.Add(-15*time.Second))
			assessment.Name, assessment.Version = rule.Name, rule.Version
			preserveAlert(&assessment, previous, rule.TargetName, now, uncertain)
			results[i] = assessment
			if err != nil {
				failures[i] = fmt.Errorf("evaluate metric rule %s: %w", rule.Name, err)
			}
		})
	}
	group.Wait()
	return results, errors.Join(failures...)
}

func assess(ctx context.Context, reader Reader, targets TargetReader, namespace string, rule api.MetricRule, end time.Time) (api.MetricAssessment, bool, error) {
	kind, resourceKind := "Capacity", "PersistentVolumeClaim"
	if rule.SLO != nil {
		kind, resourceKind = "SLO", "Deployment"
	}
	result := unavailable("TargetUnavailable")
	result.Kind = kind
	if targets == nil {
		return result, true, nil
	}
	target, err := targets.ResolveMetricTarget(ctx, namespace, resourceKind, rule.TargetName)
	if err != nil {
		return result, true, err
	}
	if target.UID == "" {
		return result, false, nil
	}
	if target.Namespace != namespace || target.Kind != resourceKind || target.Name != rule.TargetName || len(target.UID) > 128 {
		return result, true, errors.New("metric target identity did not match the rule scope")
	}
	switch {
	case reader == nil:
		result = unavailable("SourceDisabled")
	case rule.SLO != nil:
		start := end.Add(-time.Duration(rule.SLO.LongSeconds)*time.Second - TrafficStep)
		var points []TrafficPoint
		points, err = reader.Traffic(ctx, target, start, end)
		result = evaluateSLO(*rule.SLO, points, end)
	default:
		start := end.Add(-time.Duration(rule.Capacity.LookbackMinutes)*time.Minute - CapacityStep)
		var points []CapacityPoint
		points, err = reader.Capacity(ctx, target, start, end)
		result = evaluateCapacity(*rule.Capacity, points, end)
	}
	if err != nil {
		result = unavailable("SourceUnavailable")
	}
	result.Kind = kind
	result.Target = &api.ResourceIdentity{Kind: target.Kind, Name: target.Name, UID: types.UID(target.UID)}
	return result, false, err
}

func preserveAlert(result *api.MetricAssessment, previous []api.MetricAssessment, targetName string, now time.Time, identityUncertain bool) {
	if result.State == Healthy {
		return
	}
	for _, old := range previous {
		if old.Name != result.Name || old.Version != result.Version || old.Kind != result.Kind ||
			old.ActiveSince == nil || old.Target == nil || old.Target.Name != targetName {
			continue
		}
		if result.Target == nil && identityUncertain {
			result.Target = old.Target
		}
		if result.Target != nil && *result.Target == *old.Target {
			result.ActiveSince = old.ActiveSince
		}
		break
	}
	if result.ActiveSince == nil && result.State == Firing {
		started := metav1.NewTime(now.UTC())
		result.ActiveSince = &started
	}
}
