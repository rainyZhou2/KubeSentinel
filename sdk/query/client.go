// Package query provides an HTTPS client for KubeOperator's read-only Query API.
package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	v1 "github.com/rainyZhou2/KubeOperator/api/query/v1"
)

const (
	requestTimeout   = 30 * time.Second
	maxOriginBytes   = 2048
	maxResponseBytes = 16 << 20
)

var (
	ErrRedirect         = errors.New("query API redirect rejected")
	ErrResponseTooLarge = errors.New("query API response exceeds the size limit")
	ErrTokenRequired    = errors.New("Kubernetes bearer token required")
)

// TokenProvider supplies the caller's current Kubernetes bearer token and honors context cancellation.
type TokenProvider func(context.Context) (string, error)

// APIError describes an unsuccessful HTTP response and any structured API details it contained.
type APIError struct {
	StatusCode int
	Details    v1.Error
}

func (e *APIError) Error() string {
	if e.Details.Code == "" {
		return fmt.Sprintf("query API returned HTTP %d", e.StatusCode)
	}
	return fmt.Sprintf("query API returned HTTP %d (%s): %s", e.StatusCode, e.Details.Code, e.Details.Message)
}

// Client queries one fixed HTTPS origin with a 30-second request deadline and a 16 MiB response limit.
// It is safe for concurrent use with a concurrent TokenProvider.
type Client struct {
	origin        url.URL
	http          http.Client
	tokenProvider TokenProvider
}

// NewClient uses the supplied HTTP client's TLS transport and timeout. A nil token provider permits public discovery only.
func NewClient(baseURL string, httpClient *http.Client, tokenProvider TokenProvider) (*Client, error) {
	if len(baseURL) > maxOriginBytes {
		return nil, errors.New("query API origin exceeds the size limit")
	}
	origin, err := url.Parse(baseURL)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil || origin.Opaque != "" ||
		origin.RawQuery != "" || origin.ForceQuery || strings.Contains(baseURL, "#") ||
		(origin.Path != "" && origin.Path != "/") || origin.RawPath != "" {
		return nil, errors.New("query API base URL must be an HTTPS origin")
	}
	if httpClient == nil {
		return nil, errors.New("query API requires an HTTP client configured for TLS")
	}
	return &Client{
		origin: *origin,
		http: http.Client{
			Transport: httpClient.Transport,
			Timeout:   httpClient.Timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		tokenProvider: tokenProvider,
	}, nil
}

func execute[T any](ctx context.Context, client *Client, method, path string, params url.Values, body any, needsToken bool) (T, error) {
	var result T
	payload, err := client.request(ctx, method, path, params, body, needsToken)
	if err != nil {
		return result, err
	}
	if len(payload) == 0 || payload[0] != '{' {
		return result, errors.New("query API response must be a JSON object")
	}
	var decoded T
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return result, fmt.Errorf("decode query API response: %w", err)
	}
	return decoded, nil
}

func (c *Client) request(ctx context.Context, method, path string, params url.Values, body any, needsToken bool) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	requestURL := c.origin
	requestURL.Path = path
	requestURL.RawQuery = params.Encode()
	var requestBody io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode query API request: %w", err)
		}
		requestBody = bytes.NewReader(encoded)
	}

	request, err := http.NewRequestWithContext(ctx, method, requestURL.String(), requestBody)
	if err != nil {
		return nil, fmt.Errorf("create query API request: %w", err)
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if needsToken {
		token, err := c.token(ctx)
		if err != nil {
			return nil, err
		}
		request.Header.Set("Authorization", "Bearer "+token)
	}

	response, err := c.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("query API request failed: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		return nil, ErrRedirect
	}
	if response.ContentLength > maxResponseBytes {
		return nil, ErrResponseTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read query API response: %w", err)
	}
	if len(data) > maxResponseBytes {
		return nil, ErrResponseTooLarge
	}
	if response.StatusCode != http.StatusOK {
		apiErr := &APIError{StatusCode: response.StatusCode}
		var details v1.Error
		if json.Unmarshal(data, &details) == nil {
			apiErr.Details = details
		}
		return nil, apiErr
	}
	contentType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		return nil, errors.New("query API response must use application/json")
	}
	return bytes.TrimSpace(data), nil
}

func (c *Client) token(ctx context.Context) (string, error) {
	if c.tokenProvider == nil {
		return "", ErrTokenRequired
	}
	token, err := c.tokenProvider(ctx)
	if err != nil {
		return "", fmt.Errorf("obtain Kubernetes bearer token: %w", err)
	}
	if token == "" {
		return "", ErrTokenRequired
	}
	if len(token) > v1.MaxBearerTokenBytes || !isBearerToken(token) {
		return "", errors.New("invalid Kubernetes bearer token")
	}
	return token, nil
}

func isBearerToken(token string) bool {
	for i := range len(token) {
		if token[i] < '!' || token[i] > '~' || token[i] == ',' {
			return false
		}
	}
	return true
}
