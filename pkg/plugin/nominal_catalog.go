package plugin

import (
	"cmp"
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
	"github.com/nominal-io/nominal-api-go/timeseries/channelmetadata"
	channelmetadataapi "github.com/nominal-io/nominal-api-go/timeseries/channelmetadata/api"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/rid"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

// catalogCacheTTL controls how long fetched assets and channel metadata are cached.
const catalogCacheTTL = 5 * time.Minute

// failedLookupCacheTTL keeps a failed channel metadata lookup from repeating on every refresh.
const failedLookupCacheTTL = 30 * time.Second

// A cache-miss load runs detached from its caller, so this is the only bound on
// that work. For a channel type lookup it covers the asset fetch, the channel
// metadata call, and any channel searches after it.
const detachedLookupTimeout = 30 * time.Second

// channelTypeAssetTimeout bounds the asset fetch of a channel type lookup, so that a slow fetch leaves
// most of detachedLookupTimeout for the channel metadata call. The fetch goes on detached and fills
// the asset cache for the next lookup.
const channelTypeAssetTimeout = 10 * time.Second

const maxChannelVariables = 5000

// channelTypeWait bounds how long queries wait for channel types. Past it they run with their saved
// type, and the lookup goes on to fill the cache for the next refresh.
const channelTypeWait = 3 * time.Second

// channelSearchConcurrency caps the channel searches one channel type lookup runs at once.
const channelSearchConcurrency = 4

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
	// keep, when set, reports whether a fresh value stays when an overlapping load stores value.
	keep func(fresh, value V) bool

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
	// Overlapping loads can finish out of order; a late failure must not replace a fresh value.
	if old, ok := c.entries[key]; ok && old.err == nil && now.Before(old.expiresAt) &&
		(err != nil || c.keep != nil && c.keep(old.value, value)) {
		return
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
	channelMetadata   channelmetadata.ChannelMetadataServiceClient

	assetCache   *ttlCache[*assetItem]
	assetBatches singleflight.Group
	// channelTypes holds getChannelDataType values by channelKey, "" for a channel not found.
	channelTypes       *ttlCache[string]
	channelTypeBatches singleflight.Group
}

func newNominalCatalog(assetService assetservice.AssetServiceClient, datasourceService datasourceservice.DataSourceServiceClient, channelMetadata channelmetadata.ChannelMetadataServiceClient) *NominalCatalog {
	channelTypes := newTTLCache[string](catalogCacheTTL)
	channelTypes.failureTTL = failedLookupCacheTTL
	// A lookup that started before a channel existed must not hide the type a newer one found.
	channelTypes.keep = func(fresh, value string) bool { return value == "" && fresh != "" }
	return &NominalCatalog{
		assetService:      assetService,
		datasourceService: datasourceService,
		channelMetadata:   channelMetadata,
		assetCache:        newTTLCache[*assetItem](catalogCacheTTL),
		channelTypes:      channelTypes,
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
			rid := r.String()
			out = AssetDataSource{Type: "dataset", Dataset: &rid}
			return nil
		},
		func(r runapi.ConnectionRid) error {
			rid := r.String()
			out = AssetDataSource{Type: "connection", Connection: &rid}
			return nil
		},
		func(r runapi.LogSetRid) error {
			rid := r.String()
			out = AssetDataSource{Type: "logSet", LogSet: &rid}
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
	pickerSortField   = assetapi.New_AssetSortField("RELEVANCE")
	variableSortField = assetapi.New_AssetSortField(assetapi.AssetSortField_CREATED_AT)
	pickerAssetSort   = assetapi.AssetSortOptions{Field: &pickerSortField, IsDescending: true}
	variableAssetSort = assetapi.AssetSortOptions{Field: &variableSortField}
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

// channelKey names a channel in a dataset, or in a data scope of an asset.
type channelKey struct {
	source  string // a dataset or asset RID
	scope   string // the asset's data scope; empty for a dataset
	channel string
}

// channelTypeCacheKey quotes the key's parts so that they cannot run together.
func channelTypeCacheKey(k channelKey) string {
	return fmt.Sprintf("%q|%q|%q", k.source, k.scope, k.channel)
}

// ChannelTypes returns the getChannelDataType value of each channel it finds. Uncached channels share
// one asset lookup and one channel metadata call, plus a channel search for each channel that call
// returns no row for. A channel is left out when it was not found, its lookup failed, or the lookup
// took longer than channelTypeWait.
func (c *NominalCatalog) ChannelTypes(ctx context.Context, config *models.PluginSettings, channels []channelKey) map[channelKey]string {
	scope := newCacheScope(ctx, config)
	types := make(map[channelKey]string)
	var missing []channelKey
	var missingKeys []string
	for _, k := range channels {
		if entry, hit := c.channelTypes.lookup(scope, channelTypeCacheKey(k)); hit {
			if entry.value != "" {
				types[k] = entry.value
			}
		} else if !slices.Contains(missing, k) {
			missing = append(missing, k)
			missingKeys = append(missingKeys, channelTypeCacheKey(k))
		}
	}
	if len(missing) == 0 || c.channelMetadata == nil {
		return types
	}
	// Callers asking for the same channels share one lookup.
	slices.Sort(missingKeys)
	waitCtx, cancel := context.WithTimeout(ctx, channelTypeWait)
	defer cancel()
	fetched, err := detachedFlight(waitCtx, &c.channelTypeBatches, scope, strings.Join(missingKeys, "\x00"), func(loadCtx context.Context) (map[channelKey]string, error) {
		fetched, err := c.fetchChannelTypes(loadCtx, config, missing)
		if err != nil {
			log.DefaultLogger.Warn("Channel type lookup failed; queries use their saved type", "channels", len(missing), "error", err)
		}
		for _, k := range missing {
			if t, ok := fetched[k]; ok {
				c.channelTypes.store(scope, channelTypeCacheKey(k), t, nil)
			} else {
				// A failed lookup, or an asset or data scope that is not found and may be stale, is tried again soon.
				c.channelTypes.store(scope, channelTypeCacheKey(k), "", cmp.Or(err, errChannelMetadataUnavailable))
			}
		}
		return fetched, nil
	})
	if err != nil {
		// The caller stopped waiting: the wait cap passed or the request ended.
		log.DefaultLogger.Debug("Channel types not ready; queries use their saved type", "channels", len(missing), "error", err)
	}
	for k, t := range fetched {
		if t != "" {
			types[k] = t
		}
	}
	return types
}

// errChannelMetadataUnavailable marks a channel whose asset or data scope was not found.
var errChannelMetadataUnavailable = errors.New("channel metadata unavailable")

// fetchChannelTypes looks up channel types with one asset lookup, for the assets not cached, and one
// channel metadata call. A channel that call returns no row for is then looked up with a channel
// search. A channel that its data sources do not have gets "". A channel whose asset or data scope
// is not found, or whose search fails, is left out. When the asset lookup or a search fails, the
// other channels are still looked up, and the error is returned with their types.
func (c *NominalCatalog) fetchChannelTypes(ctx context.Context, config *models.PluginSettings, channels []channelKey) (map[channelKey]string, error) {
	var assetRids []string
	for _, k := range channels {
		if !ridHasType(k.source, "dataset") && !slices.Contains(assetRids, k.source) {
			assetRids = append(assetRids, k.source)
		}
	}
	var assets map[string]assetItem
	var assetErr error
	if len(assetRids) > 0 {
		assetCtx, cancel := context.WithTimeout(ctx, channelTypeAssetTimeout)
		assets, assetErr = c.FetchAssetsByRid(assetCtx, config, assetRids)
		cancel()
	}
	sources := make(map[channelKey][]rids.DataSourceRid, len(channels))
	var requests []channelmetadataapi.GetChannelMetadataRequest
	for _, k := range channels {
		var dataSources []rids.DataSourceRid
		if parsed, err := rid.ParseRID(k.source); err == nil && parsed.Type == "dataset" {
			dataSources = []rids.DataSourceRid{rids.DataSourceRid(parsed)}
		} else if asset, ok := assets[k.source]; ok {
			dataSources = c.DataSourceRidsForScope(&asset, k.scope)
		}
		if len(dataSources) == 0 {
			continue
		}
		sources[k] = dataSources
		for _, dataSource := range dataSources {
			requests = append(requests, channelmetadataapi.GetChannelMetadataRequest{ChannelIdentifier: channelmetadataapi.ChannelIdentifier{
				ChannelName: api.Channel(k.channel), DataSourceRid: dataSource,
			}})
		}
	}
	types := make(map[channelKey]string, len(sources))
	if len(requests) == 0 {
		return types, assetErr
	}
	resp, err := c.channelMetadata.BatchGetChannelMetadata(ctx, bearertoken.Token(config.Secrets.AuthToken),
		channelmetadataapi.BatchGetChannelMetadataRequest{Requests: requests})
	if err != nil {
		return nil, err
	}
	found := make(map[channelmetadataapi.ChannelIdentifier]string, len(resp.Responses))
	for _, metadata := range resp.Responses {
		found[metadata.ChannelIdentifier] = getChannelDataType(metadata.DataType)
	}
	var unmatched []channelKey
	for k, dataSources := range sources {
		types[k] = ""
		hasRow := false
		for _, dataSource := range dataSources {
			t, ok := found[channelmetadataapi.ChannelIdentifier{ChannelName: api.Channel(k.channel), DataSourceRid: dataSource}]
			hasRow = hasRow || ok
			if t != "" {
				types[k] = t
				break
			}
		}
		if !hasRow {
			unmatched = append(unmatched, k)
		}
	}
	// The metadata call has no row for a channel of a derived dataset, which has no stored series
	// of its own. Channel search finds it.
	var searches errgroup.Group
	searches.SetLimit(channelSearchConcurrency)
	var mu sync.Mutex
	for _, k := range unmatched {
		searches.Go(func() error {
			t, err := recoverLoad(ctx, func(ctx context.Context) (string, error) {
				return c.searchChannelType(ctx, config, sources[k], k.channel)
			})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				delete(types, k)
				return err
			}
			types[k] = t
			return nil
		})
	}
	return types, errors.Join(assetErr, searches.Wait())
}

// searchChannelType finds the type of channel with an exact-match channel search. It returns ""
// when no row has that name and a type.
func (c *NominalCatalog) searchChannelType(ctx context.Context, config *models.PluginSettings, dataSources []rids.DataSourceRid, channel string) (string, error) {
	resp, err := c.datasourceService.SearchChannels(ctx, bearertoken.Token(config.Secrets.AuthToken), datasourceapi.SearchChannelsRequest{
		// The API filters on ExactMatch (case-insensitive contains) but orders by
		// similarity to FuzzySearchText. Without it the wanted row can page out.
		FuzzySearchText: fuzzySearchTextFor(channel),
		ExactMatch:      []string{channel},
		DataSources:     dataSources,
	})
	if err != nil {
		return "", err
	}
	for _, result := range resp.Results {
		if t := getChannelDataType(result.DataType); string(result.Name) == channel && t != "" {
			return t, nil
		}
	}
	return "", nil
}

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

// getChannelMetadataDescription extracts description from channel metadata
func getChannelMetadataDescription(channel datasourceapi.ChannelMetadata) string {
	if channel.Description != nil {
		return *channel.Description
	}
	return fmt.Sprintf("Channel: %s", string(channel.Name))
}

// getChannelDataType normalizes the API's SeriesDataType to "string", "log", or "numeric".
// Returns empty string if the metadata is not available (treated as numeric for backward compatibility).
func getChannelDataType(dataType *api.SeriesDataType) string {
	if dataType == nil {
		return ""
	}
	switch dataType.Value() {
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
