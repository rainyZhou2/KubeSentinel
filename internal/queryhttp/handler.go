package queryhttp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	wire "github.com/rainyZhou2/KubeOperator/api/query/v1"
	"github.com/rainyZhou2/KubeOperator/internal/query"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const (
	inFlightLimit = 4
	queryTimeout  = 20 * time.Second
)

type handler struct {
	service *query.Service
	slots   chan struct{}
	graphs  chan struct{}
}

type endpoint func(http.ResponseWriter, *http.Request) error

func New(service *query.Service) http.Handler {
	h := &handler{service: service, slots: make(chan struct{}, inFlightLimit), graphs: make(chan struct{}, 1)}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", h.route(http.MethodGet, false, health))
	mux.HandleFunc("/readyz", h.route(http.MethodGet, false, health))
	mux.HandleFunc("/v1/capabilities", h.route(http.MethodGet, false, func(w http.ResponseWriter, _ *http.Request) error {
		return respond(w, service.Capabilities())
	}))
	mux.HandleFunc("/v1/openapi.json", h.route(http.MethodGet, false, func(w http.ResponseWriter, _ *http.Request) error {
		_, err := w.Write(wire.OpenAPI)
		return err
	}))
	mux.HandleFunc("/v1/resources", h.route(http.MethodGet, true, paged(h, service.ListResources)))
	mux.HandleFunc("/v1/resources/{name}", h.route(http.MethodGet, true, named(h, "name", service.Resource)))
	mux.HandleFunc("/v1/incidents", h.route(http.MethodGet, true, paged(h, service.ListIncidents)))
	mux.HandleFunc("/v1/incidents/{id}", h.route(http.MethodGet, true, named(h, "id", service.Incident)))
	mux.HandleFunc("/v1/events", h.route(http.MethodGet, true, paged(h, service.ListEvents)))
	mux.HandleFunc("/v1/actions/{id}", h.route(http.MethodGet, true, named(h, "id", service.Action)))
	mux.HandleFunc("/v1/report", h.route(http.MethodGet, true, h.report))
	mux.HandleFunc("/v1/topology/query", h.route(http.MethodPost, true, h.topology))
	mux.HandleFunc("/v1/rca/analyze", h.route(http.MethodPost, true, h.analyze))
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) { writeError(w, query.ErrNotFound) })

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", rand.Text())
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

func (h *handler) route(method string, protected bool, handle endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method {
			w.Header().Set("Allow", method)
			writeError(w, methodProblem)
			return
		}
		if !protected {
			_ = handle(w, r)
			return
		}
		token, ok := bearer(r.Header)
		if !ok {
			writeError(w, authProblem)
			return
		}
		select {
		case h.slots <- struct{}{}:
			defer func() { <-h.slots }()
		default:
			writeError(w, limitProblem)
			return
		}
		ctx, cancel := context.WithTimeout(query.WithBearer(r.Context(), token), queryTimeout)
		defer cancel()
		if err := handle(w, r.WithContext(ctx)); err != nil {
			writeError(w, err)
		}
	}
}

func health(w http.ResponseWriter, _ *http.Request) error {
	return respond(w, struct {
		Status string `json:"status"`
	}{"ok"})
}

func paged[T any](h *handler, read func(context.Context, query.PageOptions) (T, error)) endpoint {
	return func(w http.ResponseWriter, r *http.Request) error {
		opts, err := h.queryOptions(r, true)
		if err != nil {
			return err
		}
		return readResponse(w, func() (T, error) { return read(r.Context(), opts) })
	}
}

func named[T any](h *handler, segment string, read func(context.Context, string) (T, error)) endpoint {
	return func(w http.ResponseWriter, r *http.Request) error {
		if _, err := h.queryOptions(r, false); err != nil {
			return err
		}
		name := r.PathValue(segment)
		if !validName(name) {
			return inputProblem
		}
		return readResponse(w, func() (T, error) { return read(r.Context(), name) })
	}
}

func (h *handler) report(w http.ResponseWriter, r *http.Request) error {
	if _, err := h.queryOptions(r, false); err != nil {
		return err
	}
	return readResponse(w, func() (wire.Report, error) { return h.service.Report(r.Context()) })
}

func (h *handler) topology(w http.ResponseWriter, r *http.Request) error {
	options, err := readStrings(w, r, "namespace")
	if err != nil {
		return err
	}
	if err := h.scope(options["namespace"]); err != nil {
		return err
	}
	select {
	case h.graphs <- struct{}{}:
		defer func() { <-h.graphs }()
	default:
		return limitProblem
	}
	return readResponse(w, func() (wire.Topology, error) { return h.service.Topology(r.Context()) })
}

func (h *handler) analyze(w http.ResponseWriter, r *http.Request) error {
	options, err := readStrings(w, r, "namespace", "incidentId")
	if err != nil {
		return err
	}
	if err := h.scope(options["namespace"]); err != nil {
		return err
	}
	id := options["incidentId"]
	if !validName(id) {
		return inputProblem
	}
	return readResponse(w, func() (wire.Analysis, error) { return h.service.Analyze(r.Context(), id) })
}

func readResponse[T any](w http.ResponseWriter, read func() (T, error)) error {
	result, err := read()
	if err != nil {
		return err
	}
	return respond(w, result)
}

func respond(w http.ResponseWriter, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return internalProblem
	}
	_, _ = w.Write(body)
	return nil
}

type problem struct {
	status    int
	code      string
	message   string
	retryable bool
}

func (p *problem) Error() string { return p.code }

var (
	inputProblem    = &problem{400, "invalid_request", "The request parameters are invalid.", false}
	authProblem     = &problem{401, "unauthorized", "A valid Kubernetes bearer token is required.", false}
	scopeProblem    = &problem{403, "forbidden", "The caller is not allowed to perform this query.", false}
	missingProblem  = &problem{404, "not_found", "The requested record was not found.", false}
	methodProblem   = &problem{405, "method_not_allowed", "The HTTP method is not supported for this path.", false}
	expiredProblem  = &problem{410, "cursor_expired", "Start a new list without a cursor.", false}
	sizeProblem     = &problem{413, "request_too_large", "The request exceeds the supported size.", false}
	contentProblem  = &problem{415, "unsupported_media_type", "The request requires application/json.", false}
	limitProblem    = &problem{429, "rate_limited", "Query capacity is temporarily exhausted.", true}
	internalProblem = &problem{500, "internal", "The query response could not be produced.", false}
	upstreamProblem = &problem{503, "unavailable", "The Kubernetes query is temporarily unavailable.", true}
)

func writeError(w http.ResponseWriter, err error) {
	var detail *problem
	if !errors.As(err, &detail) {
		detail = classify(err)
	}
	switch detail.status {
	case http.StatusUnauthorized:
		w.Header().Set("WWW-Authenticate", "Bearer")
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		w.Header().Set("Retry-After", "1")
	}
	w.WriteHeader(detail.status)
	_ = json.NewEncoder(w).Encode(wire.Error{Code: detail.code, Message: detail.message,
		RequestID: w.Header().Get("X-Request-ID"), Retryable: detail.retryable})
}

func classify(err error) *problem {
	switch {
	case apierrors.IsUnauthorized(err):
		return authProblem
	case apierrors.IsForbidden(err):
		return scopeProblem
	case apierrors.IsNotFound(err), errors.Is(err, query.ErrNotFound):
		return missingProblem
	case apierrors.IsResourceExpired(err), apierrors.IsGone(err):
		return expiredProblem
	case apierrors.IsBadRequest(err), apierrors.IsInvalid(err), errors.Is(err, query.ErrInvalidCursor):
		return inputProblem
	case apierrors.IsTooManyRequests(err):
		return limitProblem
	default:
		return upstreamProblem
	}
}
