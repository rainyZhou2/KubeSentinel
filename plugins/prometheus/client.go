package prometheus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	requestsMetric = "kubeoperator:sli_requests:count30s"
	errorsMetric   = "kubeoperator:sli_errors:count30s"
	latencyMetric  = "kubeoperator:sli_p95:milliseconds30s"
	segment        = 30 * time.Second
	maxWindow      = 15 * time.Minute
	maxBody        = 256 << 10
)

type Client struct {
	queryURL string
	http     *http.Client
}

// New configures a client for an operator-managed Prometheus server or query gateway.
func New(endpoint string) (*Client, error) {
	base, err := url.Parse(endpoint)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.User != nil || base.RawQuery != "" || base.ForceQuery || strings.Contains(endpoint, "#") || base.RawPath != "" {
		return nil, errors.New("Prometheus endpoint must be an HTTP(S) base URL without credentials, a query, a fragment, or an escaped path")
	}
	base.Path = strings.TrimSuffix(base.Path, "/") + "/api/v1/query"
	transport := &http.Transport{
		DialContext:            (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:      true,
		MaxConnsPerHost:        4,
		MaxIdleConns:           4,
		IdleConnTimeout:        30 * time.Second,
		TLSHandshakeTimeout:    3 * time.Second,
		ResponseHeaderTimeout:  4 * time.Second,
		MaxResponseHeaderBytes: 32 << 10,
	}
	return &Client{
		queryURL: base.String(),
		http: &http.Client{
			Transport:     transport,
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// Observe returns evidence from contiguous complete recording-rule segments inside the requested window.
// A nil result and nil error indicates insufficient or unreliable evidence.
func (c *Client) Observe(ctx context.Context, namespace, deployment string, uid types.UID, start, end time.Time) (*api.SLIWindow, error) {
	if len(validation.IsDNS1123Label(namespace)) != 0 || len(validation.IsDNS1123Subdomain(deployment)) != 0 || uid == "" || len(uid) > 253 {
		return nil, errors.New("invalid Prometheus observation target")
	}
	duration := end.Sub(start)
	if duration < segment || duration > maxWindow {
		return nil, nil
	}
	// PromQL range selectors are left-open; include the exact earliest eligible millisecond.
	first := start.Add(segment)
	firstMS := first.UnixMilli()
	if time.UnixMilli(firstMS).Before(first) {
		firstMS++
	}
	widthMS := end.UnixMilli() - firstMS + 1
	if widthMS <= 0 {
		return nil, nil
	}
	selector := fmt.Sprintf(`{__name__=~"%s|%s|%s",namespace=%s,deployment=%s,deployment_uid=%s}[%dms]`,
		requestsMetric, errorsMetric, latencyMetric, strconv.Quote(namespace), strconv.Quote(deployment), strconv.Quote(string(uid)), widthMS)
	series, err := c.query(ctx, selector, time.UnixMilli(end.UnixMilli()))
	if err != nil {
		return nil, err
	}
	return aggregate(series, namespace, deployment, string(uid), start, end), nil
}

type series struct {
	Metric     map[string]string   `json:"metric"`
	Values     [][]json.RawMessage `json:"values"`
	Histograms []json.RawMessage   `json:"histograms"`
}

func (c *Client) query(ctx context.Context, selector string, at time.Time) ([]series, error) {
	form := url.Values{"query": {selector}, "time": {at.UTC().Format(time.RFC3339Nano)}, "timeout": {"3s"}}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.queryURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("create Prometheus query: %w", err)
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.Header.Set("Accept", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("perform Prometheus query: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Prometheus query returned HTTP %d", response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxBody+1))
	if err != nil {
		return nil, fmt.Errorf("read Prometheus query response: %w", err)
	}
	if len(body) > maxBody {
		return nil, errors.New("Prometheus query response exceeds size limit")
	}
	var reply struct {
		Status   string   `json:"status"`
		Warnings []string `json:"warnings"`
		Infos    []string `json:"infos"`
		Data     struct {
			ResultType string   `json:"resultType"`
			Result     []series `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return nil, fmt.Errorf("decode Prometheus query response: %w", err)
	}
	if reply.Status != "success" || reply.Data.ResultType != "matrix" {
		return nil, errors.New("Prometheus query did not return a successful matrix result")
	}
	if len(reply.Warnings) != 0 || len(reply.Infos) != 0 {
		return nil, nil
	}
	return reply.Data.Result, nil
}
