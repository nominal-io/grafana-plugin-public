package plugin

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	assetapi "github.com/nominal-io/nominal-api-go/scout/asset/api"
	"github.com/palantir/pkg/rid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type NominalResourceHandler struct {
	datasource *Datasource
}

func newNominalResourceHandler(datasource *Datasource) *NominalResourceHandler {
	return &NominalResourceHandler{datasource: datasource}
}

func (h *NominalResourceHandler) Handle(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	path := normalizeResourcePath(req.Path)

	switch path {
	case "channels":
		log.DefaultLogger.Debug("Handling channels search request")
		return h.handleChannelsSearch(ctx, req, sender)
	case "assets":
		log.DefaultLogger.Debug("Handling assets variable request")
		return h.handleAssetsVariable(ctx, req, sender)
	case "datascopes":
		return h.handleDatascopesVariable(ctx, req, sender)
	case "channelvariables":
		return h.handleChannelVariables(ctx, req, sender)
	case "event-labels":
		return h.handleEventLabels(ctx, req, sender)
	case "tag-keys":
		return h.handleTagSearch(ctx, req, sender, false)
	case "tag-values":
		return h.handleTagSearch(ctx, req, sender, true)
	case "datasets":
		return serveGRPCRoute(ctx, h.datasource, req, sender, "datasets", nil, h.datasource.searchDatasets)
	case "datasets-by-rid":
		return serveGRPCRoute(ctx, h.datasource, req, sender, "datasets-by-rid", checkRids("dataset", 0), h.datasource.datasetsByRid)
	case "runs":
		return serveGRPCRoute(ctx, h.datasource, req, sender, "runs", func(b runsRequest) string { return invalidRid(b.AssetRids, "asset") }, h.datasource.searchRuns)
	case "runs-by-rid":
		return serveGRPCRoute(ctx, h.datasource, req, sender, "runs-by-rid", checkRids("run", maxRunRids), h.datasource.runsByRid)
	case "oauth/start":
		return h.handleOAuthStart(ctx, req, sender)
	case "oauth/login":
		return h.handleOAuthLogin(ctx, req, sender)
	case "oauth/callback":
		return h.handleOAuthCallback(ctx, req, sender)
	case "oauth/status":
		return h.handleOAuthStatus(ctx, req, sender)
	case "oauth/logout":
		return h.handleOAuthLogout(ctx, req, sender)
	// Old names kept for browser tabs holding a stale bundle.
	case "search-assets", "scout/v1/search-assets":
		return h.handleSearchAssets(ctx, req, sender)
	case "assets-by-rid", "scout/v1/asset/multiple":
		return h.handleAssetsByRid(ctx, req, sender)
	}

	return jsonErrorResponse(sender, http.StatusNotFound, "Unknown resource path")
}

func normalizeResourcePath(path string) string {
	return strings.TrimLeft(path, "/")
}

func jsonBytesResponse(sender backend.CallResourceResponseSender, status int, body []byte) error {
	return sender.Send(&backend.CallResourceResponse{
		Status: status,
		Headers: map[string][]string{
			"Content-Type": {"application/json"},
		},
		Body: body,
	})
}

func jsonMarshalResponse(sender backend.CallResourceResponseSender, status int, body any) error {
	responseBytes, err := json.Marshal(body)
	if err != nil {
		log.DefaultLogger.Error("Failed to marshal resource response", "error", err)
		return jsonBytesResponse(sender, http.StatusInternalServerError, []byte(`{"error":"Failed to marshal response"}`))
	}
	return jsonBytesResponse(sender, status, responseBytes)
}

func jsonErrorResponse(sender backend.CallResourceResponseSender, status int, message string) error {
	return jsonMarshalResponse(sender, status, map[string]string{"error": message})
}

// withErrorSource tags every response sent through it with source, which Grafana uses to tell the plugin's own
// failures from those of the services it calls.
func withErrorSource(sender backend.CallResourceResponseSender, source backend.ErrorSource) backend.CallResourceResponseSender {
	return backend.CallResourceResponseSenderFunc(func(resp *backend.CallResourceResponse) error {
		resp.ErrorSource = source
		return sender.Send(resp)
	})
}

// nominalErrorResponse replies like jsonErrorResponse for a failed Nominal call. It counts as a downstream error
// only when Nominal answered with a status; a call that never got an answer stays a plugin error.
func nominalErrorResponse(sender backend.CallResourceResponseSender, httpStatus int, err error, message string) error {
	source := backend.ErrorSourcePlugin
	if grpcStatus, ok := status.FromError(err); extractErrorDetails(err).Status != 0 || ok && grpcStatus.Code() != codes.Unknown {
		source = backend.ErrorSourceFromHTTPStatus(httpStatus)
	}
	return jsonErrorResponse(withErrorSource(sender, source), httpStatus, message)
}

func decodeResourceJSON(body []byte, sender backend.CallResourceResponseSender, target any, logMessage string) (bool, error) {
	if err := json.Unmarshal(body, target); err != nil {
		log.DefaultLogger.Error(logMessage, "error", err)
		return false, jsonErrorResponse(sender, http.StatusBadRequest, "Invalid request body")
	}
	return true, nil
}

func decodeOptionalResourceJSON(req *backend.CallResourceRequest, sender backend.CallResourceResponseSender, target any, logMessage string) (bool, error) {
	if req.Body == nil || len(req.Body) == 0 {
		return true, nil
	}
	return decodeResourceJSON(req.Body, sender, target, logMessage)
}

func (d *Datasource) loadResourceSettings(ctx context.Context, sender backend.CallResourceResponseSender, logMessage string) (*models.PluginSettings, bool, error) {
	config, err := models.LoadPluginSettings(d.settings)
	if err != nil {
		log.DefaultLogger.Error(logMessage, "error", err)
		return nil, false, jsonErrorResponse(sender, http.StatusInternalServerError, "Failed to load settings")
	}
	if err := d.applyOAuthCredential(ctx, config); err != nil {
		return nil, false, jsonErrorResponse(withErrorSource(sender, backend.ErrorSourceDownstream), credentialErrorStatus(err), err.Error())
	}
	return config, true, nil
}

func requirePost(req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) (bool, error) {
	if req.Method == http.MethodPost {
		return true, nil
	}
	return false, jsonErrorResponse(sender, http.StatusMethodNotAllowed, "Method not allowed. Use POST.")
}

// assetSearchRequest is the body of the search-assets route.
type assetSearchRequest struct {
	SearchText string `json:"searchText"`
	// Query is where a browser tab still running the previous frontend sends the text.
	Query struct {
		SearchText string `json:"searchText"`
	} `json:"query"`
}

// handleSearchAssets serves the asset picker: up to pickerAssetLimit assets that match any word of
// the text, best title match first.
func (h *NominalResourceHandler) handleSearchAssets(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	if ok, err := requirePost(req, sender); !ok {
		return err
	}
	var search assetSearchRequest
	if ok, err := decodeResourceJSON(req.Body, sender, &search, "Failed to parse search-assets request body"); !ok {
		return err
	}
	config, ok, err := h.datasource.loadResourceSettings(ctx, sender, "search-assets: failed to load settings")
	if !ok {
		return err
	}
	text := cmp.Or(search.SearchText, search.Query.SearchText)
	assets, err := h.datasource.nominalCatalog.searchAssets(ctx, config, assetapi.NewSearchAssetsQueryFromSearchText(text), pickerAssetLimit, pickerAssetSort)
	if err != nil {
		return nominalAPIErrorResponse(sender, err, "search-assets")
	}
	return jsonMarshalResponse(sender, http.StatusOK, map[string][]assetItem{"results": assets})
}

func (h *NominalResourceHandler) handleAssetsByRid(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	if ok, err := requirePost(req, sender); !ok {
		return err
	}
	var rids []string
	if ok, err := decodeResourceJSON(req.Body, sender, &rids, "Failed to parse assets-by-rid request body"); !ok {
		return err
	}
	if len(rids) == 0 {
		return jsonErrorResponse(sender, http.StatusBadRequest, "Invalid request body")
	}
	for _, r := range rids {
		if _, err := rid.ParseRID(r); err != nil {
			return jsonErrorResponse(sender, http.StatusBadRequest, "Invalid asset RID")
		}
	}
	config, ok, err := h.datasource.loadResourceSettings(ctx, sender, "assets-by-rid: failed to load settings")
	if !ok {
		return err
	}
	assets, err := h.datasource.nominalCatalog.FetchAssetsByRid(ctx, config, rids)
	if err != nil {
		return nominalAPIErrorResponse(sender, err, "assets-by-rid")
	}
	return jsonMarshalResponse(sender, http.StatusOK, assets)
}

// ridsRequest is the body of the routes that look items up by RID.
type ridsRequest struct {
	Rids []string `json:"rids"`
}

// invalidRid returns the error message for the first value that is not a RID of ridType, or "".
func invalidRid(values []string, ridType string) string {
	if slices.ContainsFunc(values, func(v string) bool { return !ridHasType(v, ridType) }) {
		return "Invalid " + ridType + " RID"
	}
	return ""
}

// checkRids validates a ridsRequest: at least one RID, at most maxRids (zero means no limit),
// all of ridType.
func checkRids(ridType string, maxRids int) func(ridsRequest) string {
	return func(b ridsRequest) string {
		if len(b.Rids) == 0 || (maxRids > 0 && len(b.Rids) > maxRids) {
			return "Invalid request body"
		}
		return invalidRid(b.Rids, ridType)
	}
}

// serveGRPCRoute serves a POST route backed by a gRPC call: it decodes the body into B, replies 400
// with the message check returns (a nil check accepts every body), then replies with fetch's result.
func serveGRPCRoute[B, R any](
	ctx context.Context, d *Datasource, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender,
	route string, check func(B) string, fetch func(context.Context, *models.PluginSettings, B) (R, error),
) error {
	if ok, err := requirePost(req, sender); !ok {
		return err
	}
	var body B
	if ok, err := decodeResourceJSON(req.Body, sender, &body, "Failed to parse "+route+" request body"); !ok {
		return err
	}
	if check != nil {
		if message := check(body); message != "" {
			return jsonErrorResponse(sender, http.StatusBadRequest, message)
		}
	}
	config, ok, err := d.loadResourceSettings(ctx, sender, route+": failed to load settings")
	if !ok {
		return err
	}
	result, err := fetch(ctx, config, body)
	if err != nil {
		return grpcErrorResponse(ctx, sender, err, route)
	}
	return jsonMarshalResponse(sender, http.StatusOK, result)
}

// grpcErrorResponse logs a failed gRPC call and replies with the HTTP status for its code.
func grpcErrorResponse(ctx context.Context, sender backend.CallResourceResponseSender, err error, route string) error {
	if errors.Is(err, errNoGRPCService) {
		return jsonErrorResponse(sender, http.StatusBadRequest, status.Convert(err).Message())
	}
	logError := log.DefaultLogger.Error
	// Grafana cancels a dropdown search when a newer one starts, and nothing reads the reply.
	if errors.Is(ctx.Err(), context.Canceled) {
		logError = log.DefaultLogger.Debug
	}
	logError("Nominal API request failed", "error", err, "route", route)
	code := grafanaStatus(status.Code(err))
	message := "Nominal API request failed"
	if code == backend.StatusBadRequest {
		message += ". Check the data source configuration."
	}
	return nominalErrorResponse(sender, int(code), err, message)
}

// nominalAPIErrorResponse logs a failed Nominal API call and replies with the status Nominal
// answered with. A call the plugin's own deadline cut off gets 504, and any other call without an
// answer gets 502. A 5xx that the API client retried until the deadline keeps its status, because the
// client returns the last answer.
func nominalAPIErrorResponse(sender backend.CallResourceResponseSender, err error, route string) error {
	logErrorWithConjureFields("Nominal API request failed", err, "route", route)
	httpStatus := upstreamStatus(err)
	if extractErrorDetails(err).Status == 0 && errors.Is(err, context.DeadlineExceeded) {
		httpStatus = http.StatusGatewayTimeout
	}
	return nominalErrorResponse(sender, httpStatus, err, appendInstanceID("Nominal API request failed", err))
}
