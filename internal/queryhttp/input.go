package queryhttp

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	wire "github.com/rainyZhou2/KubeOperator/api/query/v1"
	"github.com/rainyZhou2/KubeOperator/internal/query"
	"k8s.io/apimachinery/pkg/util/validation"
)

const maxBodyBytes = 4096

func bearer(headers http.Header) (string, bool) {
	values := headers.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, token, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" || len(token) > wire.MaxBearerTokenBytes {
		return "", false
	}
	for i := range len(token) {
		if token[i] < '!' || token[i] > '~' || token[i] == ',' {
			return "", false
		}
	}
	return token, true
}

func (h *handler) scope(namespace string) error {
	if len(validation.IsDNS1123Label(namespace)) != 0 {
		return inputProblem
	}
	if namespace != h.service.Namespace() {
		return scopeProblem
	}
	return nil
}

func validName(value string) bool { return len(validation.IsDNS1123Subdomain(value)) == 0 }

func (h *handler) queryOptions(r *http.Request, paginated bool) (query.PageOptions, error) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || r.ContentLength != 0 {
		return query.PageOptions{}, inputProblem
	}
	for key, values := range params {
		if len(values) != 1 || (key != "namespace" && (!paginated || (key != "limit" && key != "cursor"))) {
			return query.PageOptions{}, inputProblem
		}
	}
	if err := h.scope(params.Get("namespace")); err != nil {
		return query.PageOptions{}, err
	}
	options := query.PageOptions{Limit: wire.DefaultLimit, Cursor: params.Get("cursor")}
	if len(options.Cursor) > wire.MaxCursorBytes {
		return query.PageOptions{}, inputProblem
	}
	if params.Has("limit") {
		limit, err := strconv.Atoi(params.Get("limit"))
		if err != nil || limit < 1 || limit > wire.MaxLimit {
			return query.PageOptions{}, inputProblem
		}
		options.Limit = limit
	}
	return options, nil
}

func readStrings(w http.ResponseWriter, r *http.Request, required ...string) (map[string]string, error) {
	typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || typ != "application/json" {
		return nil, contentProblem
	}
	if r.ContentLength > maxBodyBytes {
		return nil, sizeProblem
	}
	if r.URL.RawQuery != "" {
		return nil, inputProblem
	}
	body := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	defer body.Close()
	decoder := json.NewDecoder(body)
	first, err := decoder.Token()
	if err != nil || first != json.Delim('{') {
		return nil, decodeProblem(err)
	}
	values := make(map[string]string, len(required))
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, decodeProblem(err)
		}
		name, ok := token.(string)
		if !ok || !slices.Contains(required, name) {
			return nil, inputProblem
		}
		if _, duplicate := values[name]; duplicate {
			return nil, inputProblem
		}
		var value *string
		if err := decoder.Decode(&value); err != nil || value == nil {
			return nil, decodeProblem(err)
		}
		values[name] = *value
	}
	if _, err := decoder.Token(); err != nil {
		return nil, decodeProblem(err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, decodeProblem(err)
	}
	if len(values) != len(required) {
		return nil, inputProblem
	}
	return values, nil
}

func decodeProblem(err error) error {
	var size *http.MaxBytesError
	if errors.As(err, &size) {
		return sizeProblem
	}
	return inputProblem
}
