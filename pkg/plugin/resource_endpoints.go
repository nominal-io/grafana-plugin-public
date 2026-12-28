package plugin

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"math/bits"
	"net/http"
	"slices"
	"strconv"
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
	"golang.org/x/sync/errgroup"
)

type channelsSearchRequest struct {
	DataSourceRids []string `json:"dataSourceRids"`
	SearchText     string   `json:"searchText"`
	// ExactMatch returns only names that contain SearchText, so looking up one channel
	// cannot lose it to a page of similarly named channels.
	ExactMatch bool `json:"exactMatch"`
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
	if searchRequest.ExactMatch {
		searchChannelsRequest.FuzzySearchText = fuzzySearchTextFor(searchRequest.SearchText)
		searchChannelsRequest.ExactMatch = []string{searchRequest.SearchText}
	}

	log.DefaultLogger.Debug("Making channels search API call", "dataSourceCount", len(dataSourceRids), "searchTextLength", len(searchRequest.SearchText))

	// Make the API call using the datasource service
	channelsResponse, err := d.datasourceService.SearchChannels(ctx, bearerToken, searchChannelsRequest)
	if err != nil {
		logErrorWithConjureFields("Channels search API call failed", err)
		return jsonErrorResponse(sender, upstreamStatus(err), appendInstanceID("Channels search failed", err))
	}

	channels := make([]channelSearchResult, 0, len(channelsResponse.Results))
	for _, channel := range channelsResponse.Results {
		dataType := getChannelDataType(channel.DataType)
		if !supportedChannelDataType(dataType) {
			continue
		}
		channels = append(channels, channelSearchResult{
			Name:        string(channel.Name),
			DataSource:  channel.DataSource.String(),
			Description: getChannelMetadataDescription(channel),
			DataType:    dataType,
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
		return jsonErrorResponse(sender, upstreamStatus(err), appendInstanceID("Failed to fetch assets", err))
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
		return jsonErrorResponse(sender, upstreamStatus(err), appendInstanceID("Failed to fetch asset", err))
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
			return jsonErrorResponse(sender, upstreamStatus(err), appendInstanceID("Failed to fetch asset", err))
		}
		logErrorWithConjureFields("Channels search API call failed", err)
		return jsonErrorResponse(sender, upstreamStatus(err), appendInstanceID("Channels search failed", err))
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
	tagSearchBatchSize  = 100
	// tagSearchParallelBatches bounds the batch calls one search has in flight.
	tagSearchParallelBatches = 5
	// tagSearchMaxBadSources is how many unreadable sources one batch is split to isolate. Past
	// that, the rest of the batch is counted as failed rather than split further.
	tagSearchMaxBadSources = 2
)

// tagSearchSplitBudget is how many failed calls one batch may make. Isolating one bad source
// takes a failed call at each halving of a full batch, plus the call for the source itself.
var tagSearchSplitBudget = tagSearchMaxBadSources * (bits.Len(tagSearchBatchSize) + 1)

// tagSearchSource names a source like a query does.
type tagSearchSource struct {
	AssetRid      string `json:"assetRid"`
	DataScopeName string `json:"dataScopeName"`
	DatasetRid    string `json:"datasetRid"`
	RunRid        string `json:"runRid"`
}

// hasSearchableSource reports whether s names a dataset, or an asset or run with a data scope.
func hasSearchableSource(s tagSearchSource) bool {
	return s.DatasetRid != "" || ((s.AssetRid != "" || s.RunRid != "") && s.DataScopeName != "")
}

// tagSearchRequest lists the sources to search with one shared channel, filter set and range.
// From and To are epoch milliseconds.
type tagSearchRequest struct {
	Sources    []tagSearchSource `json:"sources"`
	Channel    string            `json:"channel"`
	TagFilters []TagFilter       `json:"tagFilters"`
	Key        string            `json:"key"`
	From       *int64            `json:"from"`
	To         *int64            `json:"to"`
}

// tagSearchResponse holds the distinct values of every source that could be read. When some sources
// failed, FailedSources counts them and Error describes the first failure.
type tagSearchResponse struct {
	Values        []string `json:"values"`
	TotalSources  int      `json:"totalSources"`
	FailedSources int      `json:"failedSources,omitempty"`
	Error         string   `json:"error,omitempty"`
}

// handleTagSearch lists the tag keys, or the values of one key, of the series the sources hold.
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
	empty := tagSearchResponse{Values: []string{}}
	sources := slices.DeleteFunc(slices.Clone(body.Sources), func(s tagSearchSource) bool {
		return !hasSearchableSource(s) || hasUnresolvedTemplateVariable(s.AssetRid, s.DataScopeName, s.DatasetRid, s.RunRid)
	})
	if len(sources) == 0 || hasUnresolvedTemplateVariable(body.Channel, body.Key) {
		return jsonMarshalResponse(sender, http.StatusOK, empty)
	}
	config, ok, err := h.datasource.loadResourceSettings(ctx, sender, "Failed to load settings for tag search")
	if !ok {
		return err
	}

	tagFilters := searchableTagFilters(body.TagFilters)
	filters := tagSearchFilters(body.Channel, time.UnixMilli(*body.From), time.UnixMilli(*body.To))
	token := bearertoken.Token(config.Secrets.AuthToken)
	service := h.datasource.tagSearchService

	ids := make([]string, 0, len(sources))
	scopes := make(map[string]computeapi1.Dataset, len(sources))
	for i, s := range sources {
		qm := NominalQueryModel{AssetRid: s.AssetRid, DataScopeName: s.DataScopeName, DatasetRid: s.DatasetRid, RunRid: s.RunRid, TagFilters: tagFilters}
		// A source whose rows can match no series has no keys or values to list.
		if qm.tagFiltersContradict() {
			continue
		}
		id := strconv.Itoa(i)
		ids = append(ids, id)
		scopes[id] = buildDataset(qm)
	}
	if len(ids) == 0 {
		return jsonMarshalResponse(sender, http.StatusOK, empty)
	}

	var fetch tagBatchFetch
	if forValues {
		fetch = tagValuesFetch(ctx, service, token, body.Key, filters, scopes)
	} else {
		fetch = func(pending map[string]string) (map[string][]string, map[string]string, error) {
			req := tagapi.BatchGetAvailableTagKeysRequest{
				Requests: map[string]tagapi.BatchGetAvailableTagKeysEntry{}, Filters: filters,
				PageTokens: map[string]api.TagName{}, PageSize: new(tagSearchPageSize),
			}
			for id, next := range pending {
				req.Requests[id] = tagapi.BatchGetAvailableTagKeysEntry{Scope: scopes[id], Context: computeapi1.Context{}}
				if next != "" {
					req.PageTokens[id] = api.TagName(next)
				}
			}
			resp, err := service.BatchGetAvailableTagKeys(ctx, token, req)
			results, next := batchPages(resp.Results, resp.NextPageTokens)
			return results, next, err
		}
	}

	values, failed, err := searchTags(ctx, fetch, ids)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			// The pickers cancel a search when a newer one starts, and nothing reads the reply.
			log.DefaultLogger.Debug("Tag search cancelled", "error", err)
		} else {
			logErrorWithConjureFields("Tag search failed", err)
		}
		if failed == len(ids) || ctx.Err() != nil {
			return jsonErrorResponse(sender, upstreamStatus(err), appendInstanceID("Tag search failed", err))
		}
	}
	resp := tagSearchResponse{Values: values, TotalSources: len(ids), FailedSources: failed}
	if err != nil {
		resp.Error = formatUserError("Tag search failed", err)
	}
	return jsonMarshalResponse(sender, http.StatusOK, resp)
}

// tagSearchFilters narrows a tag search to the series of channel, or of every channel when it is
// empty, with points between from and to.
func tagSearchFilters(channel string, from, to time.Time) tagapi.TagSearchFilters {
	filters := tagapi.TagSearchFilters{Range: api.Range{Start: timestampFromTime(from), End: timestampFromTime(to)}}
	if channel != "" {
		ch := api.Channel(channel)
		filters.Channel = &ch
	}
	return filters
}

// tagValuesFetch reads pages of the values of key in the scopes, by request id.
func tagValuesFetch(ctx context.Context, service tagapi.TagSearchServiceClient, token bearertoken.Token, key string,
	filters tagapi.TagSearchFilters, scopes map[string]computeapi1.Dataset) tagBatchFetch {
	return func(pending map[string]string) (map[string][]string, map[string]string, error) {
		req := tagapi.BatchGetAvailableTagValuesRequest{
			Requests: map[string]tagapi.BatchGetAvailableTagValuesEntry{}, TagName: api.TagName(key), Filters: filters,
			PageTokens: map[string]api.TagValue{}, PageSize: new(tagSearchPageSize),
		}
		for id, next := range pending {
			req.Requests[id] = tagapi.BatchGetAvailableTagValuesEntry{Scope: scopes[id], Context: computeapi1.Context{}}
			if next != "" {
				req.PageTokens[id] = api.TagValue(next)
			}
		}
		resp, err := service.BatchGetAvailableTagValues(ctx, token, req)
		results, next := batchPages(resp.Results, resp.NextPageTokens)
		return results, next, err
	}
}

// searchableTagFilters drops the rows still being edited (no values yet) and those a query would reject.
func searchableTagFilters(rows []TagFilter) []TagFilter {
	return slices.DeleteFunc(slices.Clone(rows), func(row TagFilter) bool {
		return len(row.Values) == 0 || tagFilterError(row, false) != nil
	})
}

// tagBatchFetch reads one page for each pending request id, starting from the id's page token
// (empty for the first page). It returns each id's values and the tokens of the ids with more pages.
type tagBatchFetch func(pending map[string]string) (results map[string][]string, next map[string]string, err error)

// batchPages converts a batch response to strings.
func batchPages[T ~string](results map[string][]T, next map[string]T) (map[string][]string, map[string]string) {
	pages := make(map[string][]string, len(results))
	for id, page := range results {
		pages[id] = make([]string, len(page))
		for i, v := range page {
			pages[id][i] = string(v)
		}
	}
	tokens := make(map[string]string, len(next))
	for id, token := range next {
		tokens[id] = string(token)
	}
	return pages, tokens
}

// searchTags reads the sources in batches, a few at a time, and returns their sorted distinct values,
// at most tagSearchMaxResults. A failed batch is split in two so readable sources still contribute. It
// returns how many sources failed and the first error. A cancelled context returns at once.
func searchTags(ctx context.Context, fetch tagBatchFetch, ids []string) ([]string, int, error) {
	chunks := slices.Collect(slices.Chunk(ids, tagSearchBatchSize))
	searches := make([]batchSearch, len(chunks))
	var g errgroup.Group
	g.SetLimit(tagSearchParallelBatches)
	for i, chunk := range chunks {
		searches[i] = batchSearch{fetch: fetch, found: map[string]struct{}{}, budget: tagSearchSplitBudget}
		g.Go(func() error { return searches[i].search(ctx, chunk) })
	}
	if err := g.Wait(); err != nil {
		return nil, 0, err
	}
	values := []string{}
	failed := 0
	var firstErr error
	for _, b := range searches {
		failed += b.failed
		firstErr = cmp.Or(firstErr, b.err)
		values = slices.AppendSeq(values, maps.Keys(b.found))
	}
	slices.Sort(values)
	values = slices.Compact(values)
	return values[:min(len(values), tagSearchMaxResults)], failed, firstErr
}

// batchSearch reads one batch of sources. Sources it cannot read are counted in failed, with the
// first such error kept in err.
type batchSearch struct {
	fetch  tagBatchFetch
	found  map[string]struct{}
	budget int
	failed int
	err    error
}

// search reads batch into found. When the batch fails with an error one source could cause, it
// searches each half the same way while the split budget lasts. It returns an error only when the
// context is cancelled.
func (b *batchSearch) search(ctx context.Context, batch []string) error {
	if b.budget == 0 {
		b.failed += len(batch)
		return nil
	}
	_, err := readTagBatch(b.fetch, batch, b.found, tagSearchMaxResults)
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return err
	}
	b.budget--
	if len(batch) == 1 || b.budget == 0 || !oneSourceCouldCause(err) {
		b.failed += len(batch)
		b.err = cmp.Or(b.err, err)
		return nil
	}
	half := len(batch) / 2
	if err := b.search(ctx, batch[:half]); err != nil {
		return err
	}
	return b.search(ctx, batch[half:])
}

// oneSourceCouldCause reports whether a batch error could come from a single source. Auth, rate
// limit, gateway and transport errors fail every call, so splitting would only repeat them.
func oneSourceCouldCause(err error) bool {
	switch extractErrorDetails(err).Status {
	case 0, http.StatusUnauthorized, http.StatusTooManyRequests, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return false
	}
	return true
}

// readTagBatch follows the page tokens of one batch until they run out or limit values are found.
// more reports whether pages were left unread.
func readTagBatch(fetch tagBatchFetch, ids []string, found map[string]struct{}, limit int) (more bool, err error) {
	pending := make(map[string]string, len(ids))
	for _, id := range ids {
		pending[id] = ""
	}
	for len(pending) > 0 && len(found) < limit {
		results, next, err := fetch(pending)
		if err != nil {
			return false, err
		}
		for _, page := range results {
			for _, v := range page {
				found[v] = struct{}{}
			}
		}
		maps.DeleteFunc(next, func(id, _ string) bool { return len(results[id]) == 0 })
		pending = next
	}
	return len(pending) > 0, nil
}
