package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"strings"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	conjurehttpclient "github.com/palantir/conjure-go-runtime/v2/conjure-go-client/httpclient"
	conjureerrors "github.com/palantir/conjure-go-runtime/v2/conjure-go-contract/errors"
	werror "github.com/palantir/witchcraft-go-error"
)

type userAgentComponents struct {
	PluginVersion  string
	GoOS           string
	GoArch         string
	GoVersion      string
	GrafanaVersion string
}

const unknownComponent = "unknown"

func userAgentComponentsFromPluginContext(pc backend.PluginContext) userAgentComponents {
	c := userAgentComponents{
		PluginVersion:  pc.PluginVersion,
		GoOS:           runtime.GOOS,
		GoArch:         runtime.GOARCH,
		GoVersion:      runtime.Version(),
		GrafanaVersion: unknownComponent,
	}
	if c.PluginVersion == "" {
		c.PluginVersion = unknownComponent
	}
	if pc.UserAgent != nil {
		if v := pc.UserAgent.GrafanaVersion(); v != "" {
			c.GrafanaVersion = v
		}
	}
	return c
}

func formatUserAgent(c userAgentComponents) string {
	goVer := strings.TrimPrefix(c.GoVersion, "go")
	return fmt.Sprintf("nominal-grafana/%s (%s-%s) go/%s grafana/%s",
		c.PluginVersion, c.GoOS, c.GoArch, goVer, c.GrafanaVersion)
}

// fallbackUserAgentString is computed once at package init — the values feeding
// it (runtime build info) cannot change at runtime, and the fallback path is
// taken on every request whose context lacks UA components.
var fallbackUserAgentString = formatUserAgent(userAgentComponents{
	PluginVersion:  unknownComponent,
	GoOS:           runtime.GOOS,
	GoArch:         runtime.GOARCH,
	GoVersion:      runtime.Version(),
	GrafanaVersion: unknownComponent,
})

type uaContextKey struct{}

func contextWithUserAgentComponents(ctx context.Context, c userAgentComponents) context.Context {
	return context.WithValue(ctx, uaContextKey{}, c)
}

func userAgentComponentsFromContext(ctx context.Context) (userAgentComponents, bool) {
	c, ok := ctx.Value(uaContextKey{}).(userAgentComponents)
	return c, ok
}

// contextWithPluginRequestIdentity decorates ctx with the User-Agent
// components derived from a Grafana PluginContext, so any downstream HTTP
// client (Conjure middleware or raw transport) carries identifying headers.
// Every Grafana entry point — QueryData, CheckHealth, CallResource — should
// call this at the top of its handler. New entry points that skip it will
// silently fall back to the "unknown" UA, which makes outbound traffic
// indistinguishable from a misconfigured caller; tests in observability_test.go
// guard against that regression for the three known entry points.
func contextWithPluginRequestIdentity(ctx context.Context, pc backend.PluginContext) context.Context {
	return contextWithUserAgentComponents(ctx, userAgentComponentsFromPluginContext(pc))
}

type userAgentTransport struct {
	next http.RoundTripper
}

func newUserAgentTransport(next http.RoundTripper) http.RoundTripper {
	if next == nil {
		next = http.DefaultTransport
	}
	return &userAgentTransport{next: next}
}

func (t *userAgentTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// Clone the request before mutating headers — RoundTripper contract.
	r := req.Clone(req.Context())
	ua := fallbackUserAgentString
	if c, ok := userAgentComponentsFromContext(r.Context()); ok {
		ua = formatUserAgent(c)
	}
	r.Header.Set("User-Agent", ua)
	return t.next.RoundTrip(r)
}

// errorDetails is the unified projection of an error's Nominal classification,
// extracted from either a typed conjureerrors.Error or a raw-HTTP *apiError.
// Status is 0 for transport-level failures that never received an HTTP response.
type errorDetails struct {
	Status     int
	InstanceID string
	Code       string
	Name       string
}

func (d errorDetails) empty() bool {
	return d.Status == 0 && d.InstanceID == "" && d.Code == "" && d.Name == ""
}

// extractErrorDetails returns the zero value when err carries no Nominal
// classification (transport-level failures or plain errors).
func extractErrorDetails(err error) errorDetails {
	if err == nil {
		return errorDetails{}
	}
	var cErr conjureerrors.Error
	if errors.As(err, &cErr) {
		return errorDetails{
			Status:     cErr.Code().StatusCode(),
			InstanceID: cErr.InstanceID().String(),
			Code:       cErr.Code().String(),
			Name:       cErr.Name(),
		}
	}
	var apiErr *apiError
	if errors.As(err, &apiErr) {
		return errorDetails{
			Status:     apiErr.Status,
			InstanceID: apiErr.InstanceID,
			Code:       apiErr.ErrorCode,
			Name:       apiErr.ErrorName,
		}
	}
	// Conjure wraps non-Conjure error responses (empty body, non-JSON, malformed
	// JSON) as a werror carrying a typed `statusCode` param rather than a
	// conjureerrors.Error — so a proxy-served 401 HTML page still classifies as
	// 401 here without reaching string matching.
	if status, ok := conjurehttpclient.StatusCodeFromError(err); ok {
		d := errorDetails{Status: status}
		// A Conjure error whose parameters do not fit the client's type for its name, such as
		// Compute:ChannelHasWrongType, is kept only as the response body.
		body, _ := werror.ParamFromError(err, "responseBody")
		var e struct{ ErrorCode, ErrorName, ErrorInstanceID string }
		if s, ok := body.(string); ok && json.Unmarshal([]byte(s), &e) == nil {
			d.Code, d.Name, d.InstanceID = e.ErrorCode, e.ErrorName, e.ErrorInstanceID
		}
		return d
	}
	return errorDetails{}
}

// logErrorWithConjureFields logs at error level with structured Conjure error
// taxonomy (instance ID, code, name) appended. extra is the caller's existing
// key/value fields, applied after the standard "error" + Conjure fields.
// A cancelled request logs at debug level: Grafana cancels a request when a newer
// one replaces it, such as a dropdown search, and nothing reads the reply.
func logErrorWithConjureFields(msg string, err error, extra ...any) {
	fields := make([]any, 0, len(extra)+2+6)
	fields = append(fields, "error", err)
	fields = append(fields, errorFieldsFromConjure(err)...)
	fields = append(fields, extra...)
	if errors.Is(err, context.Canceled) {
		log.DefaultLogger.Debug(msg, fields...)
		return
	}
	log.DefaultLogger.Error(msg, fields...)
}

// errorFieldsFromConjure returns structured Conjure-error fields for either
// the typed generated-client path or the raw-HTTP path (via *apiError). Both
// emit the same triple {error_instance_id, error_code, error_name} so log
// consumers don't have to special-case by source.
func errorFieldsFromConjure(err error) []any {
	d := extractErrorDetails(err)
	if d.empty() {
		return nil
	}
	fields := make([]any, 0, 6)
	if d.InstanceID != "" {
		fields = append(fields, "error_instance_id", d.InstanceID)
	}
	if d.Code != "" {
		fields = append(fields, "error_code", d.Code)
	}
	if d.Name != "" {
		fields = append(fields, "error_name", d.Name)
	}
	return fields
}

// appendInstanceID returns msg with " (errorInstanceId: <id>)" appended when
// err carries one. Use only when msg does not already include err.Error() —
// Conjure errors trail with an unlabeled "(id)" that would duplicate. Use
// formatUserError instead when interpolating err itself.
func appendInstanceID(msg string, err error) string {
	id := extractErrorDetails(err).InstanceID
	if id == "" {
		return msg
	}
	return fmt.Sprintf("%s (errorInstanceId: %s)", msg, id)
}

// apiError is the typed error returned by the raw-HTTP fetchers. It carries
// only the Conjure classification triple (errorCode, errorName, errorInstanceId)
// — never the response body's free-form text or the `parameters` map, both of
// which can include user-supplied values. This is the structural fix that
// makes raw-HTTP error logging match the generated-client path without
// re-leaking body content. For a failed gRPC compute call, ErrorCode and
// ErrorName hold the status code and the status message the server sent.
type apiError struct {
	Status     int
	ErrorCode  string
	ErrorName  string
	InstanceID string
}

func (e *apiError) Error() string {
	switch {
	case e.InstanceID != "":
		return fmt.Sprintf("API returned status %d: %s %s (errorInstanceId: %s)",
			e.Status, e.ErrorCode, e.ErrorName, e.InstanceID)
	case e.ErrorCode != "" || e.ErrorName != "":
		return fmt.Sprintf("API returned status %d: %s %s", e.Status, e.ErrorCode, e.ErrorName)
	default:
		return fmt.Sprintf("API returned status %d", e.Status)
	}
}

// newAPIError parses a Conjure error body when present and returns an
// *apiError carrying status + classification fields. Body content beyond the
// three classification fields is deliberately discarded.
func newAPIError(status int, body []byte) *apiError {
	e := &apiError{Status: status}
	var parsed struct {
		ErrorCode       string `json:"errorCode"`
		ErrorName       string `json:"errorName"`
		ErrorInstanceID string `json:"errorInstanceId"`
	}
	if err := json.Unmarshal(body, &parsed); err == nil {
		e.ErrorCode = parsed.ErrorCode
		e.ErrorName = parsed.ErrorName
		e.InstanceID = parsed.ErrorInstanceID
	}
	return e
}

// classifyConnectionError returns a user-facing message (with errorInstanceId
// labeled when present) and an HTTP status for a connect-time failure.
// HTTP-backed errors are classified by typed status; transport-level errors
// fall to string matching since net.Error variants don't expose a uniform
// typed surface.
func classifyConnectionError(err error) (message string, httpStatus int) {
	if d := extractErrorDetails(err); d.Status != 0 {
		if d.Status == http.StatusUnauthorized {
			return appendInstanceID("Invalid API key - authentication failed", err), http.StatusUnauthorized
		}
		return appendInstanceID("Failed to connect to Nominal API", err), http.StatusServiceUnavailable
	}

	errStr := err.Error()
	switch {
	case strings.Contains(errStr, "timeout") || strings.Contains(errStr, "context deadline exceeded"):
		return appendInstanceID("Connection timeout - unable to reach Nominal API", err), http.StatusRequestTimeout
	case strings.Contains(errStr, "connection refused") || strings.Contains(errStr, "no such host"):
		return appendInstanceID("Unable to connect to Nominal API - check base URL", err), http.StatusBadGateway
	}

	return appendInstanceID("Failed to connect to Nominal API", err), http.StatusServiceUnavailable
}

// upstreamStatus returns the HTTP status the Nominal API answered with, or 502 when it did not answer.
func upstreamStatus(err error) int {
	if s := extractErrorDetails(err).Status; s != 0 {
		return s
	}
	return http.StatusBadGateway
}

// nominalErrorResponse reports a failed Nominal API call with the status Nominal answered,
// 504 when the request ran out of time, or 502 when Nominal did not answer. A call cancelled
// by Grafana stays a 500, since nothing reads that reply. sharedKey is true in API-key mode,
// where every viewer of the data source runs as one Nominal account.
func nominalErrorResponse(prefix string, err error, sharedKey bool) backend.DataResponse {
	if errors.Is(err, context.Canceled) {
		return backend.ErrDataResponse(backend.StatusInternal, formatUserError(prefix, err))
	}
	// The query asked for more than the plugin reads, so the user narrows it, as for a 400.
	if errors.Is(err, errResponseTooLarge) {
		return backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, errResponseTooLarge.Error())
	}
	d := extractErrorDetails(err)
	status := upstreamStatus(err)
	if d.Status == 0 && errors.Is(err, context.DeadlineExceeded) {
		status = http.StatusGatewayTimeout
	}
	msg := formatUserError(prefix, err)
	if hint := throttleMessage(status, d.Name, sharedKey); hint != "" {
		msg = appendInstanceID(prefix+": "+hint, err)
	}
	return backend.ErrDataResponseWithSource(backend.Status(status), backend.ErrorSourceFromHTTPStatus(status), msg)
}

// throttleMessage explains a 429 or 503 from Nominal, and returns "" for any other status.
// reason is the throttle reason Nominal sent, when there is one.
func throttleMessage(status int, reason string, sharedKey bool) string {
	switch status {
	case http.StatusServiceUnavailable:
		return "Nominal is busy. Retry shortly."
	case http.StatusTooManyRequests:
		msg := "Nominal's request limit for this account was reached. Narrow the time range or retry shortly."
		switch reason := strings.ToLower(reason); {
		case strings.Contains(reason, "quota"):
			msg = "Nominal's read quota for this account was used up. Narrow the time range or retry in a few minutes."
		case strings.Contains(reason, "concurrent"):
			msg = "Too many Nominal queries are running at once for this account. Retry shortly or load fewer panels at once."
		}
		if sharedKey {
			msg += " All dashboards using this data source share one Nominal account's limits."
		}
		return msg
	}
	return ""
}

// formatUserError builds a "<prefix>: <details>" message with a labeled
// trace ID for any error carrying the Conjure classification triple (typed
// Conjure errors or raw-HTTP *apiError), avoiding the duplicate ID that "%v"
// on a Conjure error would produce. Falls back to fmt.Sprintf("%s: %v", ...)
// for transport-level and other unclassified errors.
func formatUserError(prefix string, err error) string {
	d := extractErrorDetails(err)
	switch {
	case d.Code != "" || d.Name != "":
		return appendInstanceID(fmt.Sprintf("%s: %s", prefix, strings.TrimSpace(d.Code+" "+d.Name)), err)
	case d.InstanceID != "":
		return appendInstanceID(prefix, err)
	case d.Status != 0:
		return fmt.Sprintf("%s: API returned status %d", prefix, d.Status)
	default:
		return fmt.Sprintf("%s: %v", prefix, err)
	}
}

func userAgentMiddleware() conjurehttpclient.Middleware {
	return conjurehttpclient.MiddlewareFunc(func(req *http.Request, next http.RoundTripper) (*http.Response, error) {
		return newUserAgentTransport(next).RoundTrip(req)
	})
}
