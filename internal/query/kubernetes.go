package query

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const maxKubernetesBody = 8 << 20

type bearerContextKey struct{}

func WithBearer(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, bearerContextKey{}, token)
}

func NewKubernetesReader(source *rest.Config) (client.Reader, error) {
	origin, err := url.Parse(source.Host)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" ||
		(origin.Path != "" && origin.Path != "/") || origin.User != nil || origin.RawQuery != "" ||
		origin.ForceQuery || origin.Fragment != "" || origin.RawFragment != "" || origin.RawPath != "" || source.Insecure ||
		(source.CAFile == "" && len(source.CAData) == 0) {
		return nil, errors.New("a fixed HTTPS Kubernetes endpoint and its CA are required")
	}
	config := &rest.Config{
		Host: origin.Scheme + "://" + origin.Host,
		TLSClientConfig: rest.TLSClientConfig{
			CAFile: source.CAFile, CAData: source.CAData, ServerName: source.ServerName,
		},
		Timeout:     8 * time.Second,
		RateLimiter: flowcontrol.NewTokenBucketRateLimiter(30, 50),
		Proxy:       func(*http.Request) (*url.URL, error) { return nil, nil },
		WrapTransport: func(base http.RoundTripper) http.RoundTripper {
			return bearerTransport{host: origin.Host, base: base}
		},
	}
	upstream, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, err
	}
	upstream.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{
		appsv1.AddToScheme, batchv1.AddToScheme, corev1.AddToScheme, discoveryv1.AddToScheme,
		api.AddToScheme, api.AddEventToScheme, api.AddActionToScheme,
	} {
		if err := register(scheme); err != nil {
			return nil, err
		}
	}
	return client.New(config, client.Options{Scheme: scheme, Mapper: queryMapper(), HTTPClient: upstream})
}

type bearerTransport struct {
	host string
	base http.RoundTripper
}

func (t bearerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	token, _ := request.Context().Value(bearerContextKey{}).(string)
	if token == "" || request.Method != http.MethodGet || request.URL.Scheme != "https" ||
		!strings.EqualFold(request.URL.Host, t.host) {
		return nil, errors.New("Kubernetes query transport rejected the request")
	}
	caller := request.Clone(request.Context())
	caller.Header.Set("Authorization", "Bearer "+token)
	response, err := t.base.RoundTrip(caller)
	if err == nil {
		response.Body = http.MaxBytesReader(nil, response.Body, maxKubernetesBody)
	}
	return response, err
}

func queryMapper() meta.RESTMapper {
	versions := []schema.GroupVersion{appsv1.SchemeGroupVersion, batchv1.SchemeGroupVersion, corev1.SchemeGroupVersion,
		discoveryv1.SchemeGroupVersion, api.GroupVersion}
	mapper := meta.NewDefaultRESTMapper(versions)
	for version, kinds := range map[schema.GroupVersion][]string{
		appsv1.SchemeGroupVersion:      {"Deployment", "ReplicaSet", "StatefulSet", "DaemonSet"},
		batchv1.SchemeGroupVersion:     {"Job", "CronJob"},
		corev1.SchemeGroupVersion:      {"Pod", "Service", "PersistentVolumeClaim"},
		discoveryv1.SchemeGroupVersion: {"EndpointSlice"},
		api.GroupVersion:               {"Incident", "ReliabilityEvent", "ReliabilityReport", "ActionRequest"},
	} {
		for _, kind := range kinds {
			mapper.Add(version.WithKind(kind), meta.RESTScopeNamespace)
		}
	}
	return mapper
}
