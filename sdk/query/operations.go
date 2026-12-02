package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"

	v1 "github.com/rainyZhou2/KubeOperator/api/query/v1"
)

const labelPattern = `[a-z0-9]([-a-z0-9]*[a-z0-9])?`

var (
	namespacePattern = regexp.MustCompile(`^` + labelPattern + `$`)
	objectPattern    = regexp.MustCompile(`^` + labelPattern + `(\.` + labelPattern + `)*$`)
)

// PageOptions requests a page size and continuation cursor. A zero limit uses the server default.
type PageOptions struct {
	Limit  int
	Cursor string
}

// Capabilities returns the public Query API discovery document.
func (c *Client) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	return execute[v1.Capabilities](ctx, c, http.MethodGet, "/v1/capabilities", nil, nil, false)
}

// OpenAPI returns the public Query API schema as valid JSON.
func (c *Client) OpenAPI(ctx context.Context) (json.RawMessage, error) {
	return execute[json.RawMessage](ctx, c, http.MethodGet, "/v1/openapi.json", nil, nil, false)
}

// ListResources returns a page of observed Deployments.
func (c *Client) ListResources(ctx context.Context, namespace string, opts PageOptions) (v1.Page[v1.Deployment], error) {
	return list[v1.Deployment](ctx, c, "/v1/resources", namespace, opts)
}

// GetResource returns a single observed Deployment.
func (c *Client) GetResource(ctx context.Context, namespace, name string) (v1.Deployment, error) {
	return getNamed[v1.Deployment](ctx, c, "/v1/resources/", namespace, name)
}

// QueryTopology reads the namespace's observed topology.
func (c *Client) QueryTopology(ctx context.Context, request v1.TopologyRequest) (v1.Topology, error) {
	if err := validateNamespace(request.Namespace); err != nil {
		return v1.Topology{}, err
	}
	return execute[v1.Topology](ctx, c, http.MethodPost, "/v1/topology/query", nil, request, true)
}

// ListIncidents returns a page of persisted incidents.
func (c *Client) ListIncidents(ctx context.Context, namespace string, opts PageOptions) (v1.Page[v1.Incident], error) {
	return list[v1.Incident](ctx, c, "/v1/incidents", namespace, opts)
}

// GetIncident reads a persisted incident by ID.
func (c *Client) GetIncident(ctx context.Context, namespace, id string) (v1.Incident, error) {
	return getNamed[v1.Incident](ctx, c, "/v1/incidents/", namespace, id)
}

// Analyze reads the incident's latest recorded deterministic analysis.
func (c *Client) Analyze(ctx context.Context, request v1.AnalysisRequest) (v1.Analysis, error) {
	if err := validateNamespace(request.Namespace); err != nil {
		return v1.Analysis{}, err
	}
	if err := validateName(request.IncidentID); err != nil {
		return v1.Analysis{}, err
	}
	return execute[v1.Analysis](ctx, c, http.MethodPost, "/v1/rca/analyze", nil, request, true)
}

// ListEvents returns a page of persisted reliability events.
func (c *Client) ListEvents(ctx context.Context, namespace string, opts PageOptions) (v1.Page[v1.Event], error) {
	return list[v1.Event](ctx, c, "/v1/events", namespace, opts)
}

// GetAction reads an existing action and its verification status.
func (c *Client) GetAction(ctx context.Context, namespace, id string) (v1.Action, error) {
	return getNamed[v1.Action](ctx, c, "/v1/actions/", namespace, id)
}

// Report reads the latest stored namespace reliability report.
func (c *Client) Report(ctx context.Context, namespace string) (v1.Report, error) {
	if err := validateNamespace(namespace); err != nil {
		return v1.Report{}, err
	}
	return execute[v1.Report](ctx, c, http.MethodGet, "/v1/report", url.Values{"namespace": {namespace}}, nil, true)
}

func list[T any](ctx context.Context, client *Client, path, namespace string, opts PageOptions) (v1.Page[T], error) {
	if err := validateNamespace(namespace); err != nil {
		return v1.Page[T]{}, err
	}
	if opts.Limit < 0 || opts.Limit > v1.MaxLimit {
		return v1.Page[T]{}, fmt.Errorf("page limit must be between 1 and %d, or 0 for the default", v1.MaxLimit)
	}
	if len(opts.Cursor) > v1.MaxCursorBytes {
		return v1.Page[T]{}, fmt.Errorf("cursor must be at most %d bytes", v1.MaxCursorBytes)
	}
	params := url.Values{"namespace": {namespace}}
	if opts.Limit > 0 {
		params.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Cursor != "" {
		params.Set("cursor", opts.Cursor)
	}
	return execute[v1.Page[T]](ctx, client, http.MethodGet, path, params, nil, true)
}

func getNamed[T any](ctx context.Context, client *Client, path, namespace, name string) (T, error) {
	var result T
	if err := validateNamespace(namespace); err != nil {
		return result, err
	}
	if err := validateName(name); err != nil {
		return result, err
	}
	return execute[T](ctx, client, http.MethodGet, path+name, url.Values{"namespace": {namespace}}, nil, true)
}

func validateNamespace(namespace string) error {
	if len(namespace) > 63 || !namespacePattern.MatchString(namespace) {
		return errors.New("namespace must be a Kubernetes DNS label")
	}
	return nil
}

func validateName(name string) error {
	if len(name) > 253 || !objectPattern.MatchString(name) {
		return errors.New("object name or ID must be a Kubernetes DNS subdomain")
	}
	return nil
}
