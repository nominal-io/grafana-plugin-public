package plugin

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/nominal-io/nominal-api-go/api/rids"
	datasourceapi "github.com/nominal-io/nominal-api-go/datasource/api"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	"github.com/nominal-io/nominal-api-go/scout/metadata"
	tagapi "github.com/nominal-io/nominal-api-go/scout/tag/api"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/rid"
)

type channelsSearchRequest struct {
	DataSourceRids []string `json:"dataSourceRids"`
	SearchText     string   `json:"searchText"`
}

type channelSearchResult struct {
	Name        string `json:"name"`
	DataSource  string `json:"dataSource"`
	Description string `json:"description"`
	DataType    string `json:"dataType"`
}

type channelsSearchResponse struct {
	Channels []channelSearchResult `json:"channels"`
}

// handleChannelsSearch handles searching for channels in a data source
func (h *NominalResourceHandler) handleChannelsSearch(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	d := h.datasource

	log.DefaultLogger.Debug("Channels search request", "method", req.Method, "bodyBytes", len(req.Body))

	if ok, err := requirePost(req, sender); !ok {
		return err
	}

	var searchRequest channelsSearchRequest
	if ok, err := decodeResourceJSON(req.Body, sender, &searchRequest, "Failed to parse channels search request body"); !ok {
		return err
	}

	config, ok, err := d.loadResourceSettings(ctx, sender, "Failed to load settings for channels search")
	if !ok {
		return err
	}

	bearerToken := bearertoken.Token(config.Secrets.AuthToken)

	// Convert string RIDs to proper datasource RID types
	var dataSourceRids []rids.DataSourceRid
	for _, ridStr := range searchRequest.DataSourceRids {
		if parsedRid, err := rid.ParseRID(ridStr); err != nil {
			log.DefaultLogger.Warn("Failed to parse data source RID", "rid", ridStr, "error", err)
			continue
		} else {
			dataSourceRids = append(dataSourceRids, rids.DataSourceRid(parsedRid))
		}
	}

	if len(dataSourceRids) == 0 {
		log.DefaultLogger.Warn("No valid data source RIDs provided")
		return jsonErrorResponse(sender, http.StatusBadRequest, "No valid data source RIDs provided")
	}

	// Build the search request with correct field names
	searchChannelsRequest := datasourceapi.SearchChannelsRequest{
		FuzzySearchText: searchRequest.SearchText,
		DataSources:     dataSourceRids,
	}

	log.DefaultLogger.Debug("Making channels search API call", "dataSourceCount", len(dataSourceRids), "searchTextLength", len(searchRequest.SearchText))

	// Make the API call using the datasource service
	channelsResponse, err := d.datasourceService.SearchChannels(ctx, bearerToken, searchChannelsRequest)
	if err != nil {
		logErrorWithConjureFields("Channels search API call failed", err)
		return jsonErrorResponse(sender, http.StatusInternalServerError, appendInstanceID("Channels search failed", err))
	}

	channels := make([]channelSearchResult, 0, len(channelsResponse.Results))
	for _, channel := range channelsResponse.Results {
		channels = append(channels, channelSearchResult{
			Name:        string(channel.Name),
			DataSource:  channel.DataSource.String(),
			Description: getChannelMetadataDescription(channel),
			DataType:    getChannelDataType(channel),
		})
	}

	log.DefaultLogger.Debug("Channels search successful", "channelCount", len(channels))
	return jsonMarshalResponse(sender, http.StatusOK, channelsSearchResponse{Channels: channels})
}

// handleAssetsVariable handles the assets endpoint for Grafana template variables
// Returns a list of assets in MetricFindValue format: { text: "Asset Name", value: "ri.scout..." }
func (h *NominalResourceHandler) handleAssetsVariable(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	d := h.datasource

	if ok, err := requirePost(req, sender); !ok {
		return err
	}

	log.DefaultLogger.Debug("Assets variable request")

	var searchRequest assetsVariableRequest

	if ok, err := decodeOptionalResourceJSON(req, sender, &searchRequest, "Failed to parse assets variable request body"); !ok {
		return err
	}

	config, ok, err := d.loadResourceSettings(ctx, sender, "Failed to load settings for assets variable")
	if !ok {
		return err
	}

	result, err := d.templateVariableCatalog.Assets(ctx, config, searchRequest)
	if err != nil {
		logErrorWithConjureFields("Failed to fetch assets", err)
		return jsonErrorResponse(sender, http.StatusInternalServerError, appendInstanceID("Failed to fetch assets", err))
	}

	log.DefaultLogger.Debug("Assets variable request successful", "assetCount", len(result))
	return jsonMarshalResponse(sender, http.StatusOK, result)
}

// handleDatascopesVariable handles the datascopes endpoint for Grafana template variables
// Returns a list of datascopes for a given asset in MetricFindValue format: { text: "scope name", value: "scope name" }
func (h *NominalResourceHandler) handleDatascopesVariable(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	d := h.datasource

	if ok, err := requirePost(req, sender); !ok {
		return err
	}

	log.DefaultLogger.Debug("Datascopes variable request")

	var searchRequest datascopesVariableRequest

	if ok, err := decodeOptionalResourceJSON(req, sender, &searchRequest, "Failed to parse datascopes request body"); !ok {
		return err
	}

	// Validate asset RID is provided
	if searchRequest.AssetRid == "" {
		return jsonErrorResponse(sender, http.StatusBadRequest, "assetRid is required")
	}

	// Must run before loadResourceSettings so unresolved vars return [] even when
	// settings are absent/invalid (the catalog re-checks only to skip the network call).
	if hasUnresolvedTemplateVariable(searchRequest.AssetRid) {
		log.DefaultLogger.Debug("Asset RID contains unresolved template variable", "assetRid", searchRequest.AssetRid)
		return jsonBytesResponse(sender, http.StatusOK, []byte("[]"))
	}

	config, ok, err := d.loadResourceSettings(ctx, sender, "Failed to load settings for datascopes variable")
	if !ok {
		return err
	}

	result, err := d.templateVariableCatalog.Datascopes(ctx, config, searchRequest)
	if err != nil {
		logErrorWithConjureFields("Failed to fetch asset", err, "assetRid", searchRequest.AssetRid)
		return jsonErrorResponse(sender, http.StatusInternalServerError, appendInstanceID("Failed to fetch asset", err))
	}

	log.DefaultLogger.Debug("Datascopes variable request successful", "datascopeCount", len(result))
	return jsonMarshalResponse(sender, http.StatusOK, result)
}

// handleChannelVariables handles the channelvariables endpoint for Grafana template variables
// Returns a list of channel names for a given asset in MetricFindValue format: { text: "channel name", value: "channel name" }
func (h *NominalResourceHandler) handleChannelVariables(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	d := h.datasource

	if ok, err := requirePost(req, sender); !ok {
		return err
	}

	log.DefaultLogger.Debug("Channel variables request")

	var searchRequest channelVariablesRequest

	if ok, err := decodeOptionalResourceJSON(req, sender, &searchRequest, "Failed to parse channel variables request body"); !ok {
		return err
	}

	// Validate asset RID is provided
	if searchRequest.AssetRid == "" {
		return jsonErrorResponse(sender, http.StatusBadRequest, "assetRid is required")
	}

	// Must run before loadResourceSettings so unresolved vars return [] even when
	// settings are absent/invalid (the catalog re-checks only to skip the network call).
	if hasUnresolvedTemplateVariable(searchRequest.AssetRid, searchRequest.DataScopeName) {
		log.DefaultLogger.Debug("Request contains unresolved template variable", "assetRid", searchRequest.AssetRid, "dataScopeName", searchRequest.DataScopeName)
		return jsonBytesResponse(sender, http.StatusOK, []byte("[]"))
	}

	config, ok, err := d.loadResourceSettings(ctx, sender, "Failed to load settings for channel variables")
	if !ok {
		return err
	}

	result, err := d.templateVariableCatalog.ChannelVariables(ctx, config, searchRequest)
	if err != nil {
		var catalogErr *templateVariableCatalogError
		if errors.As(err, &catalogErr) && catalogErr.kind == templateVariableAssetFetchError {
			logErrorWithConjureFields("Failed to fetch asset", err, "assetRid", searchRequest.AssetRid)
			return jsonErrorResponse(sender, http.StatusInternalServerError, appendInstanceID("Failed to fetch asset", err))
		}
		logErrorWithConjureFields("Channels search API call failed", err)
		return jsonErrorResponse(sender, http.StatusInternalServerError, appendInstanceID("Channels search failed", err))
	}

	log.DefaultLogger.Debug("Channel variables request successful", "channelCount", len(result))
	return jsonMarshalResponse(sender, http.StatusOK, result)
}

const eventLabelPageSize = 100

type eventLabelsRequest struct {
	Q string `json:"q"`
}

type eventLabelsResponse struct {
	Labels []string `json:"labels"`
}

// handleEventLabels returns event labels matching the optional q substring (POST body {"q": "..."}), most used first.
func (h *NominalResourceHandler) handleEventLabels(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	d := h.datasource
	if ok, err := requirePost(req, sender); !ok {
		return err
	}
	var body eventLabelsRequest
	if ok, err := decodeOptionalResourceJSON(req, sender, &body, "Failed to parse event labels request body"); !ok {
		return err
	}
	config, ok, err := d.loadResourceSettings(ctx, sender, "Failed to load settings for event labels")
	if !ok {
		return err
	}

	request := metadata.SearchMetadataRequest{
		ResourceTypes: &[]metadata.ResourceType{metadata.New_ResourceType(metadata.ResourceType_EVENT)},
		PageSize:      new(eventLabelPageSize),
		SortBy:        metadata.New_MetadataSortField(metadata.MetadataSortField_USAGE_COUNT),
		Descending:    new(true),
	}
	if d.workspaceRid != nil {
		request.Workspaces = &[]rids.WorkspaceRid{*d.workspaceRid}
	}
	if q := strings.TrimSpace(body.Q); q != "" {
		request.SearchText = &q
	}

	result, err := d.metadataService.SearchLabels(ctx, bearertoken.Token(config.Secrets.AuthToken), request)
	if err != nil {
		logErrorWithConjureFields("Failed to search event labels", err)
		return jsonErrorResponse(sender, upstreamStatus(err), appendInstanceID("Failed to search event labels", err))
	}
	labels := make([]string, len(result.Labels))
	for i, l := range result.Labels {
		labels[i] = string(l.Label)
	}
	return jsonMarshalResponse(sender, http.StatusOK, eventLabelsResponse{Labels: labels})
}

const (
	tagSearchPageSize   = 1000
	tagSearchMaxResults = 10000
)

// tagSearchRequest names the source like a query does. From and To are epoch milliseconds.
type tagSearchRequest struct {
	AssetRid      string      `json:"assetRid"`
	DataScopeName string      `json:"dataScopeName"`
	DatasetRid    string      `json:"datasetRid"`
	Channel       string      `json:"channel"`
	TagFilters    []TagFilter `json:"tagFilters"`
	Key           string      `json:"key"`
	From          *int64      `json:"from"`
	To            *int64      `json:"to"`
}

type tagSearchResponse struct {
	Values []string `json:"values"`
}

// handleTagSearch lists the tag keys, or the values of one key, of the series a source holds.
// The other filter rows narrow the lists the same way they narrow a query.
func (h *NominalResourceHandler) handleTagSearch(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender, forValues bool) error {
	if ok, err := requirePost(req, sender); !ok {
		return err
	}
	var body tagSearchRequest
	if ok, err := decodeResourceJSON(req.Body, sender, &body, "Failed to parse tag search request body"); !ok {
		return err
	}
	if forValues && body.Key == "" {
		return jsonErrorResponse(sender, http.StatusBadRequest, "key is required")
	}
	if body.From == nil || body.To == nil {
		return jsonErrorResponse(sender, http.StatusBadRequest, "from and to are required")
	}
	hasSource := body.DatasetRid != "" || (body.AssetRid != "" && body.DataScopeName != "")
	if !hasSource || hasUnresolvedTemplateVariable(body.AssetRid, body.DataScopeName, body.DatasetRid, body.Channel, body.Key) {
		return jsonMarshalResponse(sender, http.StatusOK, tagSearchResponse{Values: []string{}})
	}
	config, ok, err := h.datasource.loadResourceSettings(ctx, sender, "Failed to load settings for tag search")
	if !ok {
		return err
	}

	qm := NominalQueryModel{
		AssetRid:      body.AssetRid,
		DataScopeName: body.DataScopeName,
		DatasetRid:    body.DatasetRid,
		// Rows still being edited (no values yet) or that a query would reject do not narrow the lists.
		TagFilters: slices.DeleteFunc(slices.Clone(body.TagFilters), func(row TagFilter) bool {
			return len(row.Values) == 0 || tagFilterError(row, false) != nil
		}),
	}
	// Rows that can match no series have no keys or values to list.
	if qm.tagFiltersContradict() {
		return jsonMarshalResponse(sender, http.StatusOK, tagSearchResponse{Values: []string{}})
	}
	scope := buildDataset(qm)
	filters := tagapi.TagSearchFilters{Range: api.Range{
		Start: timestampFromTime(time.UnixMilli(*body.From)),
		End:   timestampFromTime(time.UnixMilli(*body.To)),
	}}
	if body.Channel != "" {
		channel := api.Channel(body.Channel)
		filters.Channel = &channel
	}
	token := bearertoken.Token(config.Secrets.AuthToken)
	service := h.datasource.tagSearchService

	var values []string
	if forValues {
		values, err = readTagPages(func(next *api.TagValue) ([]api.TagValue, *api.TagValue, error) {
			resp, err := service.GetAvailableTagValues(ctx, token, tagapi.GetAvailableTagValuesRequest{
				Scope: scope, Context: computeapi1.Context{}, TagName: api.TagName(body.Key), Filters: filters,
				NextPageToken: next, PageSize: new(tagSearchPageSize),
			})
			return resp.Results, resp.NextPageToken, err
		})
	} else {
		values, err = readTagPages(func(next *api.TagName) ([]api.TagName, *api.TagName, error) {
			resp, err := service.GetAvailableTagKeys(ctx, token, tagapi.GetAvailableTagKeysRequest{
				Scope: scope, Context: computeapi1.Context{}, Filters: filters,
				NextPageToken: next, PageSize: new(tagSearchPageSize),
			})
			return resp.Results, resp.NextPageToken, err
		})
	}
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			// The pickers cancel a search when a newer one starts, and nothing reads the reply.
			log.DefaultLogger.Debug("Tag search cancelled", "error", err)
		} else {
			logErrorWithConjureFields("Tag search failed", err)
		}
		return jsonErrorResponse(sender, upstreamStatus(err), appendInstanceID("Tag search failed", err))
	}
	return jsonMarshalResponse(sender, http.StatusOK, tagSearchResponse{Values: values})
}

// readTagPages follows page tokens until they run out or tagSearchMaxResults is reached.
func readTagPages[T ~string](fetch func(next *T) ([]T, *T, error)) ([]string, error) {
	values := []string{}
	var next *T
	for {
		page, token, err := fetch(next)
		if err != nil {
			return nil, err
		}
		for _, v := range page {
			values = append(values, string(v))
		}
		if len(page) == 0 || token == nil || len(values) >= tagSearchMaxResults {
			return values[:min(len(values), tagSearchMaxResults)], nil
		}
		next = token
	}
}
