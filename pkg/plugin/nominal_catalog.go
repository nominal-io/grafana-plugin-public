package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/api/rids"
	datasourceapi "github.com/nominal-io/nominal-api-go/datasource/api"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	datasourceservice "github.com/nominal-io/nominal-api-go/scout/datasource"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/rid"
	"golang.org/x/sync/singleflight"
)

// catalogCacheTTL controls how long fetched assets and channel metadata are cached.
const catalogCacheTTL = 5 * time.Minute

// failedLookupCacheTTL keeps a failed channel metadata lookup from repeating on every refresh.
const failedLookupCacheTTL = 30 * time.Second

// A cache-miss load runs detached from its caller, so this is the only bound on
// that work. For a metadata lookup it covers the asset fetch plus the channel
// search.
const detachedLookupTimeout = 30 * time.Second

const maxChannelVariables = 5000

// channelMetadataCacheEntry holds a cached channel metadata inference result.
type channelMetadataCacheEntry struct {
	channelDataType string // a getChannelDataType value
	unit            string // raw Nominal canonical unit symbol; "" if Unit was nil or missing
}

// ttlCacheEntry is a cached load result, either a value or an error.
type ttlCacheEntry[V any] struct {
	value     V
	err       error
	expiresAt time.Time
}

// ttlCache is a mutex-guarded cache whose entries expire ttl after they are
// stored. Concurrent cache misses for the same key coalesce into one detached
// backend load.
type ttlCache[V any] struct {
	ttl time.Duration
	// failureTTL is how long a failed load is cached; zero means not at all.
	failureTTL time.Duration

	mu      sync.Mutex
	entries map[string]ttlCacheEntry[V] // guarded by mu
	// lastSweep is when expired entries were last dropped; guarded by mu.
	lastSweep time.Time
	group     singleflight.Group
}

func newTTLCache[V any](ttl time.Duration) *ttlCache[V] {
	return &ttlCache[V]{
		ttl:     ttl,
		entries: make(map[string]ttlCacheEntry[V]),
	}
}

// lookup returns the cached result for key if present and not yet expired.
func (c *ttlCache[V]) lookup(key string) (ttlCacheEntry[V], bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok || !time.Now().Before(entry.expiresAt) {
		return ttlCacheEntry[V]{}, false
	}
	return entry, true
}

// store caches a load result: a value for ttl, a failure for failureTTL.
func (c *ttlCache[V]) store(key string, value V, err error) {
	ttl := c.ttl
	if err != nil {
		ttl = c.failureTTL
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	// lookup only skips expired entries, so drop them once per ttl to keep the map from growing.
	if now.Sub(c.lastSweep) >= c.ttl {
		maps.DeleteFunc(c.entries, func(_ string, e ttlCacheEntry[V]) bool { return !now.Before(e.expiresAt) })
		c.lastSweep = now
	}
	c.entries[key] = ttlCacheEntry[V]{value: value, err: err, expiresAt: now.Add(ttl)}
}

// get returns the cached result for key, coalescing concurrent misses for the
// same key into one detachedFlight load.
func (c *ttlCache[V]) get(ctx context.Context, key string, load func(context.Context) (V, error)) (V, error) {
	if entry, hit := c.lookup(key); hit {
		return entry.value, entry.err
	}
	return detachedFlight(ctx, &c.group, key, func(workCtx context.Context) (V, error) {
		if entry, hit := c.lookup(key); hit {
			return entry.value, entry.err
		}
		v, err := recoverLoad(workCtx, load)
		c.store(key, v, err)
		return v, err
	})
}

// detachedFlight runs load once for all concurrent callers with the same key. The load is
// detached from the callers and bounded by detachedLookupTimeout, and a caller whose context
// ends stops waiting without canceling it.
func detachedFlight[V any](ctx context.Context, group *singleflight.Group, key string, load func(context.Context) (V, error)) (V, error) {
	var zero V
	// Avoid starting detached work for an already-canceled caller.
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	ch := group.DoChan(key, func() (any, error) {
		workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachedLookupTimeout)
		defer cancel()
		return recoverLoad(workCtx, load)
	})
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return zero, res.Err
		}
		return res.Val.(V), nil
	}
}

// recoverLoad returns a panic in load as its error, so the cache stores it like any
// failure. singleflight would re-panic it on a new goroutine and stop the plugin.
func recoverLoad[V any](ctx context.Context, load func(context.Context) (V, error)) (v V, err error) {
	defer func() {
		if r := recover(); r != nil {
			log.DefaultLogger.FromContext(ctx).Error("Catalog lookup panicked", "panic", r, "stack", string(debug.Stack()))
			err = errors.New("catalog lookup failed unexpectedly")
		}
	}()
	return load(ctx)
}

type NominalCatalog struct {
	resourceHTTPClient *http.Client
	datasourceService  datasourceservice.DataSourceServiceClient

	assetCache           *ttlCache[*SingleAssetResponse]
	assetBatches         singleflight.Group
	channelMetadataCache *ttlCache[channelMetadataCacheEntry]
}

func newNominalCatalog(resourceHTTPClient *http.Client, datasourceService datasourceservice.DataSourceServiceClient) *NominalCatalog {
	channelMetadataCache := newTTLCache[channelMetadataCacheEntry](catalogCacheTTL)
	channelMetadataCache.failureTTL = failedLookupCacheTTL
	return &NominalCatalog{
		resourceHTTPClient:   resourceHTTPClient,
		datasourceService:    datasourceService,
		assetCache:           newTTLCache[*SingleAssetResponse](catalogCacheTTL),
		channelMetadataCache: channelMetadataCache,
	}
}

// AssetDataSource represents the data source within an asset's data scope.
type AssetDataSource struct {
	Type       string  `json:"type"`
	Dataset    *string `json:"dataset,omitempty"`
	Connection *string `json:"connection,omitempty"`
	LogSet     *string `json:"logSet,omitempty"`
}

// AssetDataScope represents a single data scope entry on an asset.
type AssetDataScope struct {
	DataScopeName string          `json:"dataScopeName"`
	DataSource    AssetDataSource `json:"dataSource"`
}

// SingleAssetResponse represents a single asset from the batch lookup API.
type SingleAssetResponse struct {
	Rid        string           `json:"rid"`
	Title      string           `json:"title"`
	DataScopes []AssetDataScope `json:"dataScopes"`
}

// clone returns a deep copy so cached entries can never be mutated through a
// returned asset. nil-safe: not-found assets are cached and returned as nil.
func (a *SingleAssetResponse) clone() *SingleAssetResponse {
	if a == nil {
		return nil
	}
	out := *a
	if a.DataScopes != nil {
		out.DataScopes = make([]AssetDataScope, len(a.DataScopes))
		for i, scope := range a.DataScopes {
			scope.DataSource.Dataset = cloneStringPtr(scope.DataSource.Dataset)
			scope.DataSource.Connection = cloneStringPtr(scope.DataSource.Connection)
			scope.DataSource.LogSet = cloneStringPtr(scope.DataSource.LogSet)
			out.DataScopes[i] = scope
		}
	}
	return &out
}

func cloneStringPtr(s *string) *string {
	if s == nil {
		return nil
	}
	v := *s
	return &v
}

// AssetSearchResult represents a single asset returned by the search API.
type AssetSearchResult struct {
	Rid         string           `json:"rid"`
	Title       string           `json:"title"`
	Description string           `json:"description"`
	DataScopes  []AssetDataScope `json:"dataScopes"`
}

// AssetResponse represents the API response for asset search.
type AssetResponse struct {
	Results       []AssetSearchResult `json:"results"`
	NextPageToken string              `json:"nextPageToken"`
}

// isSupportedDataSourceType returns true for data source types that support channel queries.
func isSupportedDataSourceType(dsType string) bool {
	return dsType == "dataset" || dsType == "connection" || dsType == "logSet"
}

// dataSourceRidFor returns the RID string for a supported AssetDataSource.
// Returns ("", false) for unsupported types or missing RID pointers.
func dataSourceRidFor(ds AssetDataSource) (string, bool) {
	switch ds.Type {
	case "dataset":
		if ds.Dataset != nil {
			return *ds.Dataset, true
		}
	case "connection":
		if ds.Connection != nil {
			return *ds.Connection, true
		}
	case "logSet":
		if ds.LogSet != nil {
			return *ds.LogSet, true
		}
	}
	return "", false
}

func (c *NominalCatalog) HasSupportedDataSource(asset AssetSearchResult) bool {
	for _, scope := range asset.DataScopes {
		if isSupportedDataSourceType(scope.DataSource.Type) {
			return true
		}
	}
	return false
}

// FetchAssetByRid fetches a single asset by its RID using the batch lookup endpoint.
// Results are cached for catalogCacheTTL; a not-found asset is cached and returned
// as nil. The returned value is a copy, so callers may mutate it without affecting
// the cache or other callers.
func (c *NominalCatalog) FetchAssetByRid(ctx context.Context, config *models.PluginSettings, assetRid string) (*SingleAssetResponse, error) {
	asset, err := c.assetCache.get(ctx, oauthCacheKey(ctx, config.UsesOAuth(), config.Secrets.AuthToken, assetRid), func(fetchCtx context.Context) (*SingleAssetResponse, error) {
		return c.fetchAssetByRidUncached(fetchCtx, config, assetRid)
	})
	if err != nil {
		return nil, err
	}
	return asset.clone(), nil
}

// FetchAssetsByRid fetches several assets, serving cached ones from the FetchAssetByRid cache and
// fetching the rest in one request. Assets that do not exist are left out. If the request fails,
// the cached assets are still returned with the error.
func (c *NominalCatalog) FetchAssetsByRid(ctx context.Context, config *models.PluginSettings, assetRids []string) (map[string]SingleAssetResponse, error) {
	key := func(assetRid string) string {
		return oauthCacheKey(ctx, config.UsesOAuth(), config.Secrets.AuthToken, assetRid)
	}
	assets := make(map[string]SingleAssetResponse, len(assetRids))
	var missing []string
	for _, assetRid := range assetRids {
		entry, hit := c.assetCache.lookup(key(assetRid))
		switch {
		case !hit:
			missing = append(missing, assetRid)
		case entry.value != nil:
			assets[assetRid] = *entry.value.clone()
		}
	}
	if len(missing) == 0 {
		return assets, nil
	}
	// Callers asking for the same assets share one request.
	slices.Sort(missing)
	fetched, err := detachedFlight(ctx, &c.assetBatches, key(strings.Join(missing, "\x00")), func(loadCtx context.Context) (map[string]SingleAssetResponse, error) {
		fetched, err := c.fetchAssetsByRidUncached(loadCtx, config, missing)
		if err != nil {
			return nil, err
		}
		for _, assetRid := range missing {
			var cached *SingleAssetResponse
			if asset, ok := fetched[assetRid]; ok {
				cached = asset.clone()
			}
			c.assetCache.store(key(assetRid), cached, nil)
		}
		return fetched, nil
	})
	for assetRid, asset := range fetched {
		assets[assetRid] = *asset.clone()
	}
	return assets, err
}

// postNominalJSON marshals body as JSON and POSTs it to {config baseURL}+path
// with the standard Authorization and Content-Type headers. It reads and
// closes the response body itself: on non-200 it returns a typed *apiError
// carrying the upstream status and body, otherwise the raw response bytes.
func (c *NominalCatalog) postNominalJSON(ctx context.Context, config *models.PluginSettings, path string, body any) ([]byte, error) {
	baseURL := config.GetAPIBaseURL()
	if baseURL == "" {
		baseURL = defaultAPIBaseURL
	}
	baseURL = strings.TrimSuffix(baseURL, "/")

	bodyBytes, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+path, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Authorization", "Bearer "+config.Secrets.AuthToken)
	req.Header.Set("Content-Type", "application/json")

	if c.resourceHTTPClient == nil {
		return nil, fmt.Errorf("resource HTTP client is not configured")
	}
	resp, err := c.resourceHTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}

	respBody, readErr := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, newAPIError(resp.StatusCode, respBody)
	}
	if readErr != nil {
		return nil, fmt.Errorf("failed to read response body: %w", readErr)
	}

	return respBody, nil
}

func (c *NominalCatalog) fetchAssetsByRidUncached(ctx context.Context, config *models.PluginSettings, assetRids []string) (map[string]SingleAssetResponse, error) {
	body, err := c.postNominalJSON(ctx, config, "/scout/v1/asset/multiple", assetRids)
	if err != nil {
		return nil, err
	}

	var assetMap map[string]SingleAssetResponse
	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&assetMap); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}
	return assetMap, nil
}

func (c *NominalCatalog) fetchAssetByRidUncached(ctx context.Context, config *models.PluginSettings, assetRid string) (*SingleAssetResponse, error) {
	assetMap, err := c.fetchAssetsByRidUncached(ctx, config, []string{assetRid})
	if err != nil {
		return nil, err
	}
	if asset, ok := assetMap[assetRid]; ok {
		return &asset, nil
	}
	return nil, nil
}

// withWorkspaceFilter ANDs a search-assets query with a workspace clause; empty RID returns the query unchanged.
func withWorkspaceFilter(query interface{}, workspaceRid string) interface{} {
	if workspaceRid == "" {
		return query
	}
	clause := map[string]interface{}{"type": "workspace", "workspace": workspaceRid}
	if query == nil {
		return clause
	}
	return map[string]interface{}{"type": "and", "and": []interface{}{query, clause}}
}

// assetSearchQuery matches like the Nominal app's asset search: every whitespace-separated
// term must appear, case-insensitively, in the asset's name, description, labels, or properties.
func assetSearchQuery(searchText string) interface{} {
	terms := strings.Fields(searchText)
	if len(terms) == 0 {
		return map[string]interface{}{"type": "searchText", "searchText": ""}
	}
	arms := make([]interface{}, len(terms))
	for i, term := range terms {
		arms[i] = map[string]interface{}{"type": "exactSubstring", "exactSubstring": term}
	}
	if len(arms) == 1 {
		return arms[0]
	}
	return map[string]interface{}{"type": "and", "and": arms}
}

// FetchAssetsForVariable fetches assets from the Nominal API using direct HTTP calls.
func (c *NominalCatalog) FetchAssetsForVariable(ctx context.Context, config *models.PluginSettings, searchText string, maxResults int) ([]AssetResponse, error) {
	var allResults []AssetResponse
	pageToken := ""
	// One request usually covers the whole variable. Each extra page is a full search round trip.
	pageSize := min(maxResults, 1000)
	totalFetched := 0

	query := withWorkspaceFilter(assetSearchQuery(searchText), config.WorkspaceRid)

	for totalFetched < maxResults {
		requestBody := map[string]interface{}{
			"query": query,
			"sort": map[string]interface{}{
				"field":        "CREATED_AT",
				"isDescending": false,
			},
			"pageSize": pageSize,
		}
		if pageToken != "" {
			requestBody["nextPageToken"] = pageToken
		}

		body, err := c.postNominalJSON(ctx, config, "/scout/v1/search-assets", requestBody)
		if err != nil {
			return nil, err
		}

		var assetResp AssetResponse
		if err := json.NewDecoder(bytes.NewReader(body)).Decode(&assetResp); err != nil {
			return nil, fmt.Errorf("failed to decode response: %w", err)
		}

		allResults = append(allResults, assetResp)
		totalFetched += len(assetResp.Results)

		if assetResp.NextPageToken == "" || len(assetResp.Results) < pageSize {
			break
		}
		pageToken = assetResp.NextPageToken
	}

	return allResults, nil
}

// InferChannelMetadata verifies (or backfills) channel metadata — both data type
// and unit symbol — against the actual ChannelMetadata returned by SearchChannels.
func (c *NominalCatalog) InferChannelMetadata(ctx context.Context, config *models.PluginSettings, qm *NominalQueryModel) {
	if qm == nil || c.datasourceService == nil || strings.TrimSpace(qm.Channel) == "" {
		return
	}

	sourceRid, dataScopeName := qm.AssetRid, qm.DataScopeName
	if qm.DatasetRid != "" {
		sourceRid, dataScopeName = qm.DatasetRid, ""
	} else if strings.TrimSpace(sourceRid) == "" || strings.TrimSpace(dataScopeName) == "" {
		return
	}
	channel := qm.Channel
	cacheKey := channelMetadataCacheKey(sourceRid, dataScopeName, channel)
	lookup := func(lookupCtx context.Context) (channelMetadataCacheEntry, error) {
		dataSourceRids, err := c.sourceDataSourceRids(lookupCtx, config, sourceRid, dataScopeName)
		if err != nil {
			log.DefaultLogger.Warn("Failed to fetch asset for channel metadata inference", "sourceRid", sourceRid, "error", err)
			return channelMetadataCacheEntry{}, err
		}
		if len(dataSourceRids) == 0 {
			return channelMetadataCacheEntry{}, errChannelMetadataUnavailable
		}
		return c.searchChannelMetadata(lookupCtx, config, sourceRid, dataSourceRids, channel)
	}

	entry, err := c.channelMetadataCache.get(ctx, oauthCacheKey(ctx, config.UsesOAuth(), config.Secrets.AuthToken, cacheKey), lookup)
	if err != nil {
		// Metadata enrichment is best-effort.
		return
	}
	applyChannelMetadata(qm, entry)
}

// errChannelMetadataUnavailable marks an exit before any channel search ran. It
// is an error so it is cached only briefly: a stale asset can hide a scope.
var errChannelMetadataUnavailable = errors.New("channel metadata unavailable")

// sourceDataSourceRids returns the data sources behind a source: the dataset
// itself for a dataset RID, otherwise the data sources behind the asset's data
// scope. An unknown asset or scope gives an empty list.
func (c *NominalCatalog) sourceDataSourceRids(ctx context.Context, config *models.PluginSettings, sourceRid, dataScopeName string) ([]rids.DataSourceRid, error) {
	if parsed, err := rid.ParseRID(sourceRid); err == nil && parsed.Type == "dataset" {
		return []rids.DataSourceRid{rids.DataSourceRid(parsed)}, nil
	}
	asset, err := c.FetchAssetByRid(ctx, config, sourceRid)
	if err != nil {
		return nil, err
	}
	if asset == nil {
		return nil, nil
	}
	return c.DataSourceRidsForScope(asset, dataScopeName), nil
}

// searchChannelMetadata performs an uncached exact-match search. A completed
// search that matches nothing returns an empty entry, which is cached so the
// search is not repeated. Every other exit returns an error, which is cached only
// briefly. sourceRid names the asset or dataset in log fields.
func (c *NominalCatalog) searchChannelMetadata(ctx context.Context, config *models.PluginSettings, sourceRid string, dataSourceRids []rids.DataSourceRid, channel string) (channelMetadataCacheEntry, error) {
	bearerToken := bearertoken.Token(config.Secrets.AuthToken)
	searchRequest := datasourceapi.SearchChannelsRequest{
		// The API filters on ExactMatch (case-insensitive contains) but orders by
		// similarity to FuzzySearchText. Without it the wanted row can page out.
		FuzzySearchText: fuzzySearchTextFor(channel),
		ExactMatch:      []string{channel},
		DataSources:     dataSourceRids,
	}
	channelsResponse, err := c.datasourceService.SearchChannels(ctx, bearerToken, searchRequest)
	if err != nil {
		log.DefaultLogger.Warn("Failed to search channels for channel metadata inference", "sourceRid", sourceRid, "error", err)
		return channelMetadataCacheEntry{}, err
	}

	if entry, ok := channelMetadataEntryForExactMatch(channelsResponse.Results, channel); ok {
		return entry, nil
	}

	// Absent, paged out, or present without a data type or unit.
	log.DefaultLogger.Debug("No usable channel metadata for inference",
		"sourceRid", sourceRid, "channel", channel, "results", len(channelsResponse.Results))
	return channelMetadataCacheEntry{}, nil
}

func (c *NominalCatalog) SearchChannelsForVariables(ctx context.Context, bearerToken bearertoken.Token, dataSourceRids []rids.DataSourceRid, searchText string) ([]datasourceapi.ChannelMetadata, error) {
	if c.datasourceService == nil || len(dataSourceRids) == 0 {
		return nil, nil
	}

	exactMatch := strings.Fields(searchText)
	var fuzzySearchText string
	// Fuzzy ranking can drop matches with low scores. Send it only when every
	// substring match shares a run of at least four ASCII letters or digits.
	if rankableRun.MatchString(searchText) {
		fuzzySearchText = searchText
	}

	pageSize := 1000
	var allChannelResults []datasourceapi.ChannelMetadata
	var nextPageToken *api.Token

	for {
		searchChannelsRequest := datasourceapi.SearchChannelsRequest{
			FuzzySearchText: fuzzySearchText,
			ExactMatch:      exactMatch,
			DataSources:     dataSourceRids,
			PageSize:        &pageSize,
			NextPageToken:   nextPageToken,
		}

		channelsResponse, err := c.datasourceService.SearchChannels(ctx, bearerToken, searchChannelsRequest)
		if err != nil {
			return nil, err
		}

		allChannelResults = append(allChannelResults, channelsResponse.Results...)

		if channelsResponse.NextPageToken == nil || len(allChannelResults) >= maxChannelVariables || len(channelsResponse.Results) == 0 {
			break
		}
		nextPageToken = channelsResponse.NextPageToken
	}

	if len(allChannelResults) > maxChannelVariables {
		allChannelResults = allChannelResults[:maxChannelVariables]
	}
	return allChannelResults, nil
}

var rankableRun = regexp.MustCompile(`[A-Za-z0-9]{4}`)

// fuzzySearchTextFor leaves the search text empty unless channel has an ASCII letter or
// digit. A non-empty search text drops rows that score zero, and only those characters
// score on every database locale.
func fuzzySearchTextFor(channel string) string {
	for _, r := range channel {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			return channel
		}
	}
	return ""
}

func channelMetadataEntryForExactMatch(channels []datasourceapi.ChannelMetadata, channelName string) (channelMetadataCacheEntry, bool) {
	// Nominal enforces unique DataScopeName per asset (CreateAssetDataScope conjure
	// doc + DuplicateDataScopeNames error), so SearchChannels-exact-match returns
	// at most one case-exact result. Pick the first match with usable metadata.
	for _, channel := range channels {
		if string(channel.Name) != channelName {
			continue
		}
		entry := channelMetadataCacheEntry{
			channelDataType: getChannelDataType(channel), // "" if ChannelMetadata.DataType is nil
			unit:            getChannelUnit(channel),     // "" if Unit is nil
		}
		if entry.channelDataType == "" && entry.unit == "" {
			continue
		}
		return entry, true
	}
	return channelMetadataCacheEntry{}, false
}

// Quoted components prevent separator collisions in cache keys.
func channelMetadataCacheKey(sourceRid, dataScopeName, channel string) string {
	return fmt.Sprintf("%q|%q|%q", sourceRid, dataScopeName, channel)
}

// getChannelMetadataDescription extracts description from channel metadata
func getChannelMetadataDescription(channel datasourceapi.ChannelMetadata) string {
	if channel.Description != nil {
		return *channel.Description
	}
	return fmt.Sprintf("Channel: %s", string(channel.Name))
}

// getChannelUnit extracts the raw UCUM symbol from channel metadata.
// Returns "" if Unit is nil — treated as "no unit" downstream.
func getChannelUnit(channel datasourceapi.ChannelMetadata) string {
	if channel.Unit == nil {
		return ""
	}
	return strings.TrimSpace(channel.Unit.Symbol)
}

// getChannelDataType normalizes the API's SeriesDataType to "numeric", "string" or "log".
// Any other type, including one added to the API later, comes back as its lowercased name,
// which supportedChannelDataType rejects. Returns "" when the channel has no type, and an
// untyped channel is queried as numeric.
func getChannelDataType(channel datasourceapi.ChannelMetadata) string {
	if channel.DataType == nil {
		return ""
	}
	switch channel.DataType.Value() {
	case api.SeriesDataType_DOUBLE, api.SeriesDataType_INT, api.SeriesDataType_UINT:
		return ChannelDataTypeNumeric
	case api.SeriesDataType_STRING:
		return ChannelDataTypeString
	case api.SeriesDataType_LOG:
		return ChannelDataTypeLog
	default:
		return strings.ToLower(channel.DataType.String())
	}
}

// DataSourceRidsForScope returns the parsed DataSource RIDs from data scopes on
// the asset. An empty dataScopeName includes every supported scope.
func (c *NominalCatalog) DataSourceRidsForScope(asset *SingleAssetResponse, dataScopeName string) []rids.DataSourceRid {
	var out []rids.DataSourceRid
	for _, scope := range asset.DataScopes {
		if dataScopeName != "" && scope.DataScopeName != dataScopeName {
			continue
		}
		ridStr, ok := dataSourceRidFor(scope.DataSource)
		if !ok {
			continue
		}
		parsedRid, err := rid.ParseRID(ridStr)
		if err != nil {
			log.DefaultLogger.Warn("Failed to parse datasource RID for channel metadata inference", "rid", ridStr, "error", err)
			continue
		}
		out = append(out, rids.DataSourceRid(parsedRid))
	}
	return out
}
