package plugin

import (
	"context"
	"errors"
	"fmt"
	"maps"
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
	assetapi "github.com/nominal-io/nominal-api-go/scout/asset/api"
	assetservice "github.com/nominal-io/nominal-api-go/scout/assets"
	datasourceservice "github.com/nominal-io/nominal-api-go/scout/datasource"
	ridsapi "github.com/nominal-io/nominal-api-go/scout/rids/api"
	runapi "github.com/nominal-io/nominal-api-go/scout/run/api"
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
	channelDataType string // "string", "log", "numeric", or "" for searched-but-not-found / DataType nil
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
func (c *ttlCache[V]) lookup(scope cacheScope, key string) (ttlCacheEntry[V], bool) {
	key = scope.key(key)
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok || !time.Now().Before(entry.expiresAt) {
		return ttlCacheEntry[V]{}, false
	}
	return entry, true
}

// store caches a load result: a value for ttl, a failure for failureTTL.
func (c *ttlCache[V]) store(scope cacheScope, key string, value V, err error) {
	key = scope.key(key)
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
func (c *ttlCache[V]) get(ctx context.Context, scope cacheScope, key string, load func(context.Context) (V, error)) (V, error) {
	if entry, hit := c.lookup(scope, key); hit {
		return entry.value, entry.err
	}
	return detachedFlight(ctx, &c.group, scope, key, func(workCtx context.Context) (V, error) {
		if entry, hit := c.lookup(scope, key); hit {
			return entry.value, entry.err
		}
		v, err := recoverLoad(workCtx, load)
		c.store(scope, key, v, err)
		return v, err
	})
}

// detachedFlight runs load once for all concurrent callers with the same key. The load is
// detached from the callers and bounded by detachedLookupTimeout, and a caller whose context
// ends stops waiting without canceling it.
func detachedFlight[V any](ctx context.Context, group *singleflight.Group, scope cacheScope, key string, load func(context.Context) (V, error)) (V, error) {
	var zero V
	// Avoid starting detached work for an already-canceled caller.
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	ch := group.DoChan(scope.key(key), func() (any, error) {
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
	assetService      assetservice.AssetServiceClient
	datasourceService datasourceservice.DataSourceServiceClient

	assetCache           *ttlCache[*assetItem]
	assetBatches         singleflight.Group
	channelMetadataCache *ttlCache[channelMetadataCacheEntry]
}

func newNominalCatalog(assetService assetservice.AssetServiceClient, datasourceService datasourceservice.DataSourceServiceClient) *NominalCatalog {
	channelMetadataCache := newTTLCache[channelMetadataCacheEntry](catalogCacheTTL)
	channelMetadataCache.failureTTL = failedLookupCacheTTL
	return &NominalCatalog{
		assetService:         assetService,
		datasourceService:    datasourceService,
		assetCache:           newTTLCache[*assetItem](catalogCacheTTL),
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

// assetItem is an asset as the plugin uses it, and as the asset routes return it.
type assetItem struct {
	Rid        string           `json:"rid"`
	Title      string           `json:"title"`
	Labels     []string         `json:"labels"`
	DataScopes []AssetDataScope `json:"dataScopes"`
}

func newAssetItem(asset assetapi.Asset) assetItem {
	item := assetItem{
		Rid:        rid.ResourceIdentifier(asset.Rid).String(),
		Title:      asset.Title,
		Labels:     make([]string, len(asset.Labels)),
		DataScopes: make([]AssetDataScope, len(asset.DataScopes)),
	}
	for i, label := range asset.Labels {
		item.Labels[i] = string(label)
	}
	for i, scope := range asset.DataScopes {
		item.DataScopes[i] = AssetDataScope{DataScopeName: string(scope.DataScopeName), DataSource: newAssetDataSource(scope.DataSource)}
	}
	return item
}

// newAssetDataSource keeps the RID of a data source the plugin can query, and only the type of
// any other.
func newAssetDataSource(source runapi.DataSource) AssetDataSource {
	var out AssetDataSource
	_ = source.AcceptFuncs(
		func(r rids.DatasetRid) error {
			out = AssetDataSource{Type: "dataset", Dataset: new(r.String())}
			return nil
		},
		func(r runapi.ConnectionRid) error {
			out = AssetDataSource{Type: "connection", Connection: new(r.String())}
			return nil
		},
		func(r runapi.LogSetRid) error {
			out = AssetDataSource{Type: "logSet", LogSet: new(r.String())}
			return nil
		},
		func(rids.VideoRid) error { out.Type = "video"; return nil },
		func(rids.SpatialRid) error { out.Type = "spatial"; return nil },
		func(typeName string) error { out.Type = typeName; return nil },
	)
	return out
}

// clone returns a deep copy so cached entries can never be mutated through a
// returned asset. nil-safe: not-found assets are cached and returned as nil.
func (a *assetItem) clone() *assetItem {
	if a == nil {
		return nil
	}
	out := *a
	out.Labels = slices.Clone(a.Labels)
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

// hasSupportedScope reports whether the asset has a data scope the plugin can query.
func (a assetItem) hasSupportedScope() bool {
	return slices.ContainsFunc(a.DataScopes, func(scope AssetDataScope) bool {
		return isSupportedDataSourceType(scope.DataSource.Type)
	})
}

// FetchAssetByRid fetches a single asset by its RID using the batch lookup endpoint.
// Results are cached for catalogCacheTTL; a not-found asset is cached and returned
// as nil. The returned value is a copy, so callers may mutate it without affecting
// the cache or other callers.
func (c *NominalCatalog) FetchAssetByRid(ctx context.Context, config *models.PluginSettings, assetRid string) (*assetItem, error) {
	asset, err := c.assetCache.get(ctx, newCacheScope(ctx, config), assetRid, func(fetchCtx context.Context) (*assetItem, error) {
		assets, err := c.fetchAssetsByRidUncached(fetchCtx, config, []string{assetRid})
		if asset, ok := assets[assetRid]; ok {
			return &asset, nil
		}
		return nil, err
	})
	if err != nil {
		return nil, err
	}
	return asset.clone(), nil
}

// FetchAssetsByRid fetches several assets, serving cached ones from the FetchAssetByRid cache and
// fetching the rest in one request. Assets that do not exist are left out. If the request fails,
// the cached assets are still returned with the error.
func (c *NominalCatalog) FetchAssetsByRid(ctx context.Context, config *models.PluginSettings, assetRids []string) (map[string]assetItem, error) {
	scope := newCacheScope(ctx, config)
	assets := make(map[string]assetItem, len(assetRids))
	var missing []string
	for _, assetRid := range assetRids {
		entry, hit := c.assetCache.lookup(scope, assetRid)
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
	fetched, err := detachedFlight(ctx, &c.assetBatches, scope, strings.Join(missing, "\x00"), func(loadCtx context.Context) (map[string]assetItem, error) {
		fetched, err := c.fetchAssetsByRidUncached(loadCtx, config, missing)
		if err != nil {
			return nil, err
		}
		for _, assetRid := range missing {
			var cached *assetItem
			if asset, ok := fetched[assetRid]; ok {
				cached = asset.clone()
			}
			c.assetCache.store(scope, assetRid, cached, nil)
		}
		return fetched, nil
	})
	for assetRid, asset := range fetched {
		assets[assetRid] = *asset.clone()
	}
	return assets, err
}

// fetchAssetsByRidUncached looks the assets up by RID. A value that is not a RID matches no asset.
func (c *NominalCatalog) fetchAssetsByRidUncached(ctx context.Context, config *models.PluginSettings, assetRids []string) (map[string]assetItem, error) {
	parsed := make([]ridsapi.AssetRid, 0, len(assetRids))
	for _, assetRid := range assetRids {
		if r, err := rid.ParseRID(assetRid); err == nil {
			parsed = append(parsed, ridsapi.AssetRid(r))
		}
	}
	assets := make(map[string]assetItem, len(parsed))
	if len(parsed) == 0 {
		return assets, nil
	}
	found, err := c.assetService.GetAssets(ctx, bearertoken.Token(config.Secrets.AuthToken), parsed)
	if err != nil {
		return nil, err
	}
	for assetRid, asset := range found {
		assets[rid.ResourceIdentifier(assetRid).String()] = newAssetItem(asset)
	}
	return assets, nil
}

// The two orders the asset searches use. The picker lists the best title matches first, and newest
// first when there is no text. Variables keep their order stable as assets are added.
var (
	// RELEVANCE is newer than the pinned API client's enum.
	pickerAssetSort   = assetapi.AssetSortOptions{Field: new(assetapi.New_AssetSortField("RELEVANCE")), IsDescending: true}
	variableAssetSort = assetapi.AssetSortOptions{Field: new(assetapi.New_AssetSortField(assetapi.AssetSortField_CREATED_AT))}
)

// pickerAssetLimit is how many assets a picker search returns.
const pickerAssetLimit = 50

// searchAssets returns at least limit assets that match query in the configured workspace, in the
// given order, or every match when there are fewer. It can return more than limit.
func (c *NominalCatalog) searchAssets(ctx context.Context, config *models.PluginSettings, query assetapi.SearchAssetsQuery, limit int, sort assetapi.AssetSortOptions) ([]assetItem, error) {
	workspaceRid, err := parseWorkspaceRid(config.WorkspaceRid)
	if err != nil {
		return nil, err
	}
	if workspaceRid != nil {
		query = assetapi.NewSearchAssetsQueryFromAnd([]assetapi.SearchAssetsQuery{query, assetapi.NewSearchAssetsQueryFromWorkspace(*workspaceRid)})
	}
	// One request usually covers the whole search. Each extra page is a full search round trip.
	pageSize := min(limit, 1000)
	request := assetapi.SearchAssetsRequest{Query: query, Sort: sort, PageSize: &pageSize}
	ctx, cancel := context.WithTimeout(ctx, resourceRequestTimeout)
	defer cancel()
	token := bearertoken.Token(config.Secrets.AuthToken)
	assets := []assetItem{}
	for len(assets) < limit {
		page, err := c.assetService.SearchAssets(ctx, token, request)
		if err != nil {
			return nil, err
		}
		for _, asset := range page.Results {
			assets = append(assets, newAssetItem(asset))
		}
		if page.NextPageToken == nil || len(page.Results) < pageSize {
			break
		}
		request.NextPageToken = page.NextPageToken
	}
	return assets, nil
}

// assetSearchQuery matches like the Nominal app's asset search: every whitespace-separated
// term must appear, case-insensitively, in the asset's name, description, labels, or properties.
func assetSearchQuery(searchText string) assetapi.SearchAssetsQuery {
	terms := strings.Fields(searchText)
	if len(terms) == 0 {
		return assetapi.NewSearchAssetsQueryFromSearchText("")
	}
	arms := make([]assetapi.SearchAssetsQuery, len(terms))
	for i, term := range terms {
		arms[i] = assetapi.NewSearchAssetsQueryFromExactSubstring(term)
	}
	if len(arms) == 1 {
		return arms[0]
	}
	return assetapi.NewSearchAssetsQueryFromAnd(arms)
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

	entry, err := c.channelMetadataCache.get(ctx, newCacheScope(ctx, config), cacheKey, lookup)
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

// getChannelDataType normalizes the API's SeriesDataType to "string", "log", or "numeric".
// Returns empty string if the metadata is not available (treated as numeric for backward compatibility).
func getChannelDataType(channel datasourceapi.ChannelMetadata) string {
	if channel.DataType == nil {
		return ""
	}
	switch channel.DataType.Value() {
	case api.SeriesDataType_STRING, api.SeriesDataType_STRING_ARRAY:
		return ChannelDataTypeString
	case api.SeriesDataType_LOG:
		return ChannelDataTypeLog
	default:
		return ChannelDataTypeNumeric
	}
}

// DataSourceRidsForScope returns the parsed DataSource RIDs from data scopes on
// the asset. An empty dataScopeName includes every supported scope.
func (c *NominalCatalog) DataSourceRidsForScope(asset *assetItem, dataScopeName string) []rids.DataSourceRid {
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
