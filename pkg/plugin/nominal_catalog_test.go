package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/api/rids"
	datasourceapi "github.com/nominal-io/nominal-api-go/datasource/api"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	channelmetadataapi "github.com/nominal-io/nominal-api-go/timeseries/channelmetadata/api"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/rid"
)

func TestIsSupportedDataSourceType(t *testing.T) {
	tests := []struct {
		dsType string
		want   bool
	}{
		{dsType: "dataset", want: true},
		{dsType: "connection", want: true},
		{dsType: "logSet", want: true},
		{dsType: "video", want: false},
		{dsType: "", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.dsType, func(t *testing.T) {
			if got := isSupportedDataSourceType(tt.dsType); got != tt.want {
				t.Fatalf("isSupportedDataSourceType(%q) = %v, want %v", tt.dsType, got, tt.want)
			}
		})
	}
}

func TestDataSourceRidFor(t *testing.T) {
	datasetRid := "ri.scout.main.data-source.dataset1"
	connectionRid := "ri.scout.main.data-source.connection1"
	logSetRid := "ri.scout.main.data-source.logset1"

	tests := []struct {
		name string
		ds   AssetDataSource
		want string
		ok   bool
	}{
		{
			name: "dataset returns dataset rid",
			ds:   AssetDataSource{Type: "dataset", Dataset: &datasetRid},
			want: datasetRid,
			ok:   true,
		},
		{
			name: "connection returns connection rid",
			ds:   AssetDataSource{Type: "connection", Connection: &connectionRid},
			want: connectionRid,
			ok:   true,
		},
		{
			name: "logSet returns logSet rid",
			ds:   AssetDataSource{Type: "logSet", LogSet: &logSetRid},
			want: logSetRid,
			ok:   true,
		},
		{
			name: "dataset missing rid returns false",
			ds:   AssetDataSource{Type: "dataset"},
			ok:   false,
		},
		{
			name: "connection missing rid returns false",
			ds:   AssetDataSource{Type: "connection"},
			ok:   false,
		},
		{
			name: "logSet missing rid returns false",
			ds:   AssetDataSource{Type: "logSet"},
			ok:   false,
		},
		{
			name: "unsupported type returns false",
			ds:   AssetDataSource{Type: "video"},
			ok:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := dataSourceRidFor(tt.ds)
			if ok != tt.ok {
				t.Fatalf("ok = %v, want %v", ok, tt.ok)
			}
			if got != tt.want {
				t.Fatalf("rid = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNominalCatalogDataSourceRidsForScopeFiltersExactScope(t *testing.T) {
	datasetRid := "ri.scout.main.data-source.dataset1"
	connectionRid := "ri.scout.main.data-source.connection1"
	logSetRid := "ri.scout.main.data-source.logset1"
	malformedRid := "not-a-rid"
	unsupportedRid := "ri.scout.main.data-source.video1"
	otherRid := "ri.scout.main.data-source.other"

	asset := &SingleAssetResponse{
		Rid:   "ri.scout.main.asset.asset1",
		Title: "Test Asset",
		DataScopes: []AssetDataScope{
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: &datasetRid}},
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "connection", Connection: &connectionRid}},
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "logSet", LogSet: &logSetRid}},
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: &malformedRid}},
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "video", Dataset: &unsupportedRid}},
			{DataScopeName: "scope-b", DataSource: AssetDataSource{Type: "dataset", Dataset: &otherRid}},
		},
	}

	catalog := newNominalCatalog(nil, nil, nil)
	got := catalog.DataSourceRidsForScope(asset, "scope-a")
	if len(got) != 3 {
		t.Fatalf("len(DataSourceRidsForScope) = %d, want 3; got %v", len(got), got)
	}

	want := []string{datasetRid, connectionRid, logSetRid}
	for i, rid := range want {
		if got[i].String() != rid {
			t.Fatalf("rid[%d] = %q, want %q", i, got[i].String(), rid)
		}
	}

	if got := catalog.DataSourceRidsForScope(asset, "missing"); len(got) != 0 {
		t.Fatalf("missing scope returned %d RIDs, want 0: %v", len(got), got)
	}
}

func TestNominalCatalogDataSourceRidsForScopeSupportsExactAndAllScopes(t *testing.T) {
	datasetRid := "ri.scout.main.data-source.dataset1"
	connectionRid := "ri.scout.main.data-source.connection1"
	logSetRid := "ri.scout.main.data-source.logset1"
	otherRid := "ri.scout.main.data-source.other"
	malformedRid := "not-a-rid"
	catalog := newNominalCatalog(nil, nil, nil)

	asset := &SingleAssetResponse{
		Rid:   "ri.scout.main.asset.asset1",
		Title: "Test Asset",
		DataScopes: []AssetDataScope{
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: &datasetRid}},
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "connection", Connection: &connectionRid}},
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: &malformedRid}},
			{DataScopeName: "scope-b", DataSource: AssetDataSource{Type: "logSet", LogSet: &logSetRid}},
			{DataScopeName: "scope-c", DataSource: AssetDataSource{Type: "video", Dataset: &otherRid}},
		},
	}

	exact := catalog.DataSourceRidsForScope(asset, "scope-a")
	if len(exact) != 2 {
		t.Fatalf("exact scope RID count = %d, want 2; got %v", len(exact), exact)
	}
	if exact[0].String() != datasetRid || exact[1].String() != connectionRid {
		t.Fatalf("exact scope RIDs = %v, want [%s %s]", exact, datasetRid, connectionRid)
	}

	all := catalog.DataSourceRidsForScope(asset, "")
	if len(all) != 3 {
		t.Fatalf("all scope RID count = %d, want 3; got %v", len(all), all)
	}
	if all[0].String() != datasetRid || all[1].String() != connectionRid || all[2].String() != logSetRid {
		t.Fatalf("all scope RIDs = %v, want [%s %s %s]", all, datasetRid, connectionRid, logSetRid)
	}
}

func TestNominalCatalogHasSupportedDataSource(t *testing.T) {
	datasetRid := "ri.scout.main.data-source.dataset1"
	catalog := newNominalCatalog(nil, nil, nil)

	supported := AssetSearchResult{
		Rid:   "ri.scout.main.asset.supported",
		Title: "Supported",
		DataScopes: []AssetDataScope{
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: &datasetRid}},
		},
	}
	if !catalog.HasSupportedDataSource(supported) {
		t.Fatal("HasSupportedDataSource(supported) = false, want true")
	}

	unsupported := AssetSearchResult{
		Rid:   "ri.scout.main.asset.unsupported",
		Title: "Unsupported",
		DataScopes: []AssetDataScope{
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "video"}},
		},
	}
	if catalog.HasSupportedDataSource(unsupported) {
		t.Fatal("HasSupportedDataSource(unsupported) = true, want false")
	}
}

func TestNominalCatalogFetchAssetByRidUsesOwnCache(t *testing.T) {
	assetRid := "ri.scout.main.asset.cached"
	dataSourceRid := "ri.scout.main.data-source.dataset1"
	server, assetFetches := newCountingAssetServer(t, map[string]SingleAssetResponse{
		assetRid: {
			Rid:   assetRid,
			Title: "Cached Asset",
			DataScopes: []AssetDataScope{
				{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: &dataSourceRid}},
			},
		},
	}, nil)
	defer server.Close()

	config := &models.PluginSettings{
		BaseUrl: server.URL,
		Secrets: &models.SecretPluginSettings{
			AuthToken: "test-key",
		},
	}
	catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, nil)

	first, err := catalog.FetchAssetByRid(context.Background(), config, assetRid)
	if err != nil {
		t.Fatalf("first FetchAssetByRid returned error: %v", err)
	}
	second, err := catalog.FetchAssetByRid(context.Background(), config, assetRid)
	if err != nil {
		t.Fatalf("second FetchAssetByRid returned error: %v", err)
	}

	if first == nil || second == nil {
		t.Fatalf("expected cached asset on both calls, got first=%v second=%v", first, second)
	}
	if first.Title != "Cached Asset" || second.Title != "Cached Asset" {
		t.Fatalf("cached titles = %q/%q, want Cached Asset", first.Title, second.Title)
	}
	if int(assetFetches.Load()) != 1 {
		t.Fatalf("asset fetch count = %d, want 1", int(assetFetches.Load()))
	}
}

func TestNominalCatalogFetchAssetsByRidFetchesOnlyUncachedAssets(t *testing.T) {
	cached, uncached, missing := "ri.scout.main.asset.a", "ri.scout.main.asset.b", "ri.scout.main.asset.gone"
	server, assetFetches := newCountingAssetServer(t, map[string]SingleAssetResponse{
		cached:   {Rid: cached, Title: "A"},
		uncached: {Rid: uncached, Title: "B"},
	}, nil)
	defer server.Close()
	config := &models.PluginSettings{BaseUrl: server.URL, Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, nil)

	if _, err := catalog.FetchAssetByRid(context.Background(), config, cached); err != nil {
		t.Fatalf("FetchAssetByRid returned error: %v", err)
	}
	// The first batch fetches b and the missing asset; the second is served from the cache.
	for range 2 {
		assets, err := catalog.FetchAssetsByRid(context.Background(), config, []string{cached, uncached, missing})
		if err != nil {
			t.Fatalf("FetchAssetsByRid returned error: %v", err)
		}
		if len(assets) != 2 || assets[cached].Title != "A" || assets[uncached].Title != "B" {
			t.Fatalf("assets = %+v", assets)
		}
	}
	if got := assetFetches.Load(); got != 2 {
		t.Fatalf("asset fetch count = %d, want 2", got)
	}
}

func TestNominalCatalogFetchAssetByRidReturnsCopy(t *testing.T) {
	assetRid := "ri.scout.main.asset.copied"
	dataSourceRid := "ri.scout.main.data-source.dataset1"
	server, assetFetches := newCountingAssetServer(t, map[string]SingleAssetResponse{
		assetRid: {
			Rid:   assetRid,
			Title: "Copied Asset",
			DataScopes: []AssetDataScope{
				{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: &dataSourceRid}},
			},
		},
	}, nil)
	defer server.Close()

	config := &models.PluginSettings{
		BaseUrl: server.URL,
		Secrets: &models.SecretPluginSettings{
			AuthToken: "test-key",
		},
	}
	catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, nil)

	first, err := catalog.FetchAssetByRid(context.Background(), config, assetRid)
	if err != nil {
		t.Fatalf("first FetchAssetByRid returned error: %v", err)
	}
	if first == nil || len(first.DataScopes) != 1 || first.DataScopes[0].DataSource.Dataset == nil {
		t.Fatalf("unexpected first asset shape: %+v", first)
	}

	// Mutate everything reachable from the returned value; the cache must not see it.
	first.Title = "mutated"
	first.DataScopes[0].DataScopeName = "mutated-scope"
	*first.DataScopes[0].DataSource.Dataset = "ri.mutated"

	second, err := catalog.FetchAssetByRid(context.Background(), config, assetRid)
	if err != nil {
		t.Fatalf("second FetchAssetByRid returned error: %v", err)
	}
	if second == nil || len(second.DataScopes) != 1 || second.DataScopes[0].DataSource.Dataset == nil {
		t.Fatalf("unexpected second asset shape: %+v", second)
	}
	if second.Title != "Copied Asset" {
		t.Fatalf("cached title = %q, want Copied Asset (mutation leaked into cache)", second.Title)
	}
	if second.DataScopes[0].DataScopeName != "scope-a" {
		t.Fatalf("cached scope name = %q, want scope-a (mutation leaked into cache)", second.DataScopes[0].DataScopeName)
	}
	if got := *second.DataScopes[0].DataSource.Dataset; got != dataSourceRid {
		t.Fatalf("cached dataset RID = %q, want %q (mutation leaked into cache)", got, dataSourceRid)
	}
	if int(assetFetches.Load()) != 1 {
		t.Fatalf("asset fetch count = %d, want 1 (second call should still be served from cache)", int(assetFetches.Load()))
	}
}

// A not-found asset (a dashboard saved against a since-deleted one) caches as
// nil, which round-trips through singleflight's any value uncheckable by the compiler.
func TestNominalCatalogFetchAssetByRidCachesNotFound(t *testing.T) {
	server, assetFetches := newCountingAssetServer(t, map[string]SingleAssetResponse{}, nil)
	defer server.Close()

	config := &models.PluginSettings{
		BaseUrl: server.URL,
		Secrets: &models.SecretPluginSettings{AuthToken: "test-key"},
	}
	catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, nil)

	first, err := catalog.FetchAssetByRid(context.Background(), config, "ri.scout.main.asset.missing")
	if err != nil {
		t.Fatalf("first FetchAssetByRid returned error: %v", err)
	}
	if first != nil {
		t.Fatalf("first FetchAssetByRid = %+v, want nil for a missing asset", first)
	}

	second, err := catalog.FetchAssetByRid(context.Background(), config, "ri.scout.main.asset.missing")
	if err != nil {
		t.Fatalf("second FetchAssetByRid returned error: %v", err)
	}
	if second != nil {
		t.Fatalf("second FetchAssetByRid = %+v, want nil for a missing asset", second)
	}
	if int(assetFetches.Load()) != 1 {
		t.Fatalf("asset fetch count = %d, want 1 (the not-found result should be cached)", int(assetFetches.Load()))
	}
}

func TestNominalCatalogFetchAssetByRidSurfacesHTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, fmt.Sprintf(`{"error":"bad path %s"}`, r.URL.Path), http.StatusTeapot)
	}))
	defer server.Close()

	config := &models.PluginSettings{
		BaseUrl: server.URL,
		Secrets: &models.SecretPluginSettings{
			AuthToken: "test-key",
		},
	}
	catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, nil)

	if _, err := catalog.FetchAssetByRid(context.Background(), config, "ri.scout.main.asset.missing"); err == nil {
		t.Fatal("FetchAssetByRid error = nil, want non-nil")
	}
}

func TestNominalCatalogFetchAssetByRidRequiresResourceHTTPClient(t *testing.T) {
	assetRid := "ri.scout.main.asset.requires-client"
	dataSourceRid := "ri.scout.main.data-source.dataset1"
	server, assetFetches := newCountingAssetServer(t, map[string]SingleAssetResponse{
		assetRid: {
			Rid:   assetRid,
			Title: "Unexpected Asset",
			DataScopes: []AssetDataScope{
				{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: &dataSourceRid}},
			},
		},
	}, nil)
	defer server.Close()

	config := &models.PluginSettings{
		BaseUrl: server.URL,
		Secrets: &models.SecretPluginSettings{
			AuthToken: "test-key",
		},
	}
	catalog := newNominalCatalog(nil, &mockDatasourceService{}, nil)

	if _, err := catalog.FetchAssetByRid(context.Background(), config, assetRid); err == nil || !strings.Contains(err.Error(), "resource HTTP client is not configured") {
		t.Fatalf("FetchAssetByRid error = %v, want missing resource HTTP client error", err)
	}
	if int(assetFetches.Load()) != 0 {
		t.Fatalf("asset fetch count = %d, want 0", int(assetFetches.Load()))
	}
}

func TestTTLCacheExpiredEntryReloads(t *testing.T) {
	cache := newTTLCache[string](catalogCacheTTL)
	cache.mu.Lock()
	cache.entries["key"] = ttlCacheEntry[string]{value: "stale", expiresAt: time.Now()}
	cache.mu.Unlock()

	loads := 0
	load := func(context.Context) (string, error) {
		loads++
		return "fresh", nil
	}

	if got, err := cache.get(context.Background(), "key", load); err != nil || got != "fresh" {
		t.Fatalf("get after expiry = (%q, %v), want (fresh, nil)", got, err)
	}
	if got, err := cache.get(context.Background(), "key", load); err != nil || got != "fresh" {
		t.Fatalf("get after reload = (%q, %v), want (fresh, nil)", got, err)
	}
	if loads != 1 {
		t.Fatalf("loads = %d, want 1: the expired entry must reload once and then serve from cache", loads)
	}
}

func TestTTLCacheDropsExpiredEntriesOncePerTTL(t *testing.T) {
	cache := newTTLCache[string](catalogCacheTTL)
	expired := ttlCacheEntry[string]{expiresAt: time.Now()}
	cache.entries["old"] = expired
	cache.store("a", "a", nil)
	cache.entries["old again"] = expired
	cache.store("b", "b", nil)
	if got := slices.Sorted(maps.Keys(cache.entries)); !slices.Equal(got, []string{"a", "b", "old again"}) {
		t.Fatalf("keys = %v, want the first expired entry dropped and the second kept until the next ttl", got)
	}
}

func TestTTLCacheCachesFailureForFailureTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := newTTLCache[string](catalogCacheTTL)
		cache.failureTTL = failedLookupCacheTTL
		loads := 0
		get := func() error {
			_, err := cache.get(context.Background(), "key", func(context.Context) (string, error) {
				loads++
				return "", errors.New("upstream down")
			})
			return err
		}

		for range 2 {
			if get() == nil {
				t.Fatal("get returned nil error, want the load failure")
			}
		}
		if loads != 1 {
			t.Fatalf("loads = %d, want 1: the failure must be served from cache", loads)
		}
		time.Sleep(failedLookupCacheTTL)
		_ = get()
		if loads != 2 {
			t.Fatalf("loads = %d, want 2: the cached failure must expire after failureTTL", loads)
		}
	})
}

func TestChannelTypesCachesFailureBriefly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const datasetRid = "ri.catalog.main.dataset.fail"
		metadata := &mockChannelMetadata{err: errors.New("status 429")}
		catalog := newNominalCatalog(nil, &mockDatasourceService{}, metadata)
		config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
		key := channelKey{source: datasetRid, channel: "state"}

		for range 2 {
			if got := catalog.ChannelTypes(context.Background(), config, []channelKey{key}); len(got) != 0 {
				t.Fatalf("ChannelTypes = %v, want none after a failed lookup", got)
			}
		}
		if got := len(metadata.calls()); got != 1 {
			t.Fatalf("metadata calls = %d, want 1: the failure must not repeat on the next refresh", got)
		}
		time.Sleep(failedLookupCacheTTL)
		catalog.ChannelTypes(context.Background(), config, []channelKey{key})
		if got := len(metadata.calls()); got != 2 {
			t.Fatalf("metadata calls = %d, want 2 once the failure expires", got)
		}
	})
}

func TestTTLCacheLoadPanicIsCachedLikeAFailure(t *testing.T) {
	cache := newTTLCache[string](catalogCacheTTL)
	cache.failureTTL = failedLookupCacheTTL

	_, err := cache.get(context.Background(), "key", func(context.Context) (string, error) {
		panic("boom")
	})
	if err == nil {
		t.Fatal("get with a panicking load returned nil error")
	}

	loaded := false
	if _, again := cache.get(context.Background(), "key", func(context.Context) (string, error) {
		loaded = true
		return "ok", nil
	}); loaded || again == nil || again.Error() != err.Error() {
		t.Fatalf("second get: loaded = %v, err = %v; want the cached panic error %q", loaded, again, err)
	}
}

func TestFuzzySearchTextFor(t *testing.T) {
	cases := map[string]string{
		"temp":  "temp",
		"a-b_1": "a-b_1",
		"---":   "",
		"___":   "",
		"é":     "",
		"温度":    "",
		"温度-1":  "温度-1",
	}
	for channel, want := range cases {
		if got := fuzzySearchTextFor(channel); got != want {
			t.Errorf("fuzzySearchTextFor(%q) = %q, want %q", channel, got, want)
		}
	}
}

// secondLookupFails answers its first call after a second and fails the second call after two.
type secondLookupFails struct {
	mockChannelMetadata
	calls atomic.Int32
}

func (m *secondLookupFails) BatchGetChannelMetadata(ctx context.Context, token bearertoken.Token, req channelmetadataapi.BatchGetChannelMetadataRequest) (channelmetadataapi.BatchGetChannelMetadataResponse, error) {
	if m.calls.Add(1) == 1 {
		time.Sleep(time.Second)
		return m.mockChannelMetadata.BatchGetChannelMetadata(ctx, token, req)
	}
	time.Sleep(2 * time.Second)
	return channelmetadataapi.BatchGetChannelMetadataResponse{}, errors.New("status 429")
}

// Two lookups that share a channel can finish out of order. A failure arriving after the other
// lookup found the type does not replace it.
func TestChannelTypesKeepsFoundTypeWhenOverlappingLookupFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const datasetRid = "ri.catalog.main.dataset.overlap"
		metadata := &secondLookupFails{mockChannelMetadata: mockChannelMetadata{types: map[string]api.SeriesDataType_Value{
			datasetRid + "/a": api.SeriesDataType_STRING,
			datasetRid + "/b": api.SeriesDataType_DOUBLE,
		}}}
		catalog := newNominalCatalog(nil, &mockDatasourceService{}, metadata)
		config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
		a := channelKey{source: datasetRid, channel: "a"}
		b := channelKey{source: datasetRid, channel: "b"}
		c := channelKey{source: datasetRid, channel: "c"}

		go catalog.ChannelTypes(context.Background(), config, []channelKey{a, b})
		synctest.Wait()
		go catalog.ChannelTypes(context.Background(), config, []channelKey{a, c})
		time.Sleep(3 * time.Second)
		synctest.Wait()

		if got := catalog.ChannelTypes(context.Background(), config, []channelKey{a})[a]; got != ChannelDataTypeString {
			t.Errorf("type of a = %q, want %q kept after the later failed lookup", got, ChannelDataTypeString)
		}
		if got := len(metadata.mockChannelMetadata.calls()); got != 1 {
			t.Errorf("metadata calls = %d, want only the first lookup's: a must be served from the cache", got)
		}
	})
}

// recordingSearch answers channel searches with the channels in types, keyed by channel name, and
// fails the searches for the names in fail.
type recordingSearch struct {
	mockDatasourceService
	types map[string]api.SeriesDataType_Value
	fail  []string

	requests []datasourceapi.SearchChannelsRequest // guarded by mockDatasourceService.mu
}

func (m *recordingSearch) SearchChannels(_ context.Context, _ bearertoken.Token, req datasourceapi.SearchChannelsRequest) (datasourceapi.SearchChannelsResponse, error) {
	m.mu.Lock()
	m.requests = append(m.requests, req)
	m.mu.Unlock()
	name := req.ExactMatch[0]
	if slices.Contains(m.fail, name) {
		return datasourceapi.SearchChannelsResponse{}, errors.New("status 503")
	}
	other := api.New_SeriesDataType(api.SeriesDataType_DOUBLE)
	// A contains match with a longer name comes first and must be skipped.
	results := []datasourceapi.ChannelMetadata{{Name: api.Channel(name + "_prev"), DataType: &other}}
	if t, ok := m.types[name]; ok {
		dataType := api.New_SeriesDataType(t)
		results = append(results, datasourceapi.ChannelMetadata{Name: api.Channel(name), DataType: &dataType})
	}
	return datasourceapi.SearchChannelsResponse{Results: results}, nil
}

func (m *recordingSearch) searched() []datasourceapi.SearchChannelsRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.requests)
}

// One asset lookup and one metadata call cover channels on datasets and on asset data scopes, and
// only a channel without a metadata row is searched. A channel found nowhere and a scope that does
// not exist are left out, and the next call is served from the cache.
func TestChannelTypesLooksUpUncachedChannelsTogether(t *testing.T) {
	const (
		assetRid     = "ri.scout.main.asset.types"
		otherAsset   = "ri.scout.main.asset.unknown"
		datasetRid   = "ri.catalog.main.dataset.direct"
		scopeDataset = "ri.catalog.main.dataset.scope"
		connection   = "ri.data-source.main.connection.scope"
	)
	server, assetFetches := newCountingAssetServer(t, map[string]SingleAssetResponse{
		assetRid: {Rid: assetRid, DataScopes: []AssetDataScope{
			{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: new(scopeDataset)}},
			{DataScopeName: "scope-b", DataSource: AssetDataSource{Type: "connection", Connection: new(connection)}},
		}},
	}, nil)
	defer server.Close()
	metadata := &mockChannelMetadata{types: map[string]api.SeriesDataType_Value{
		scopeDataset + "/state": api.SeriesDataType_STRING,
		connection + "/speed":   api.SeriesDataType_DOUBLE,
		datasetRid + "/count":   api.SeriesDataType_INT,
		datasetRid + "/frame":   api.SeriesDataType_STRUCT,
	}}
	search := &recordingSearch{}
	catalog := newNominalCatalog(server.Client(), search, metadata)
	config := &models.PluginSettings{BaseUrl: server.URL, Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}

	state := channelKey{source: assetRid, scope: "scope-a", channel: "state"}
	speed := channelKey{source: assetRid, scope: "scope-b", channel: "speed"}
	count := channelKey{source: datasetRid, channel: "count"}
	frame := channelKey{source: datasetRid, channel: "frame"}
	keys := []channelKey{
		state, speed, count, frame, state,
		{source: assetRid, scope: "scope-a", channel: "gone"},
		{source: assetRid, scope: "no-such-scope", channel: "state"},
		{source: otherAsset, scope: "scope-a", channel: "state"},
	}
	want := map[channelKey]string{state: ChannelDataTypeString, speed: ChannelDataTypeNumeric, count: ChannelDataTypeNumeric, frame: "struct"}

	for range 2 {
		if got := catalog.ChannelTypes(context.Background(), config, keys); !maps.Equal(got, want) {
			t.Fatalf("ChannelTypes = %v, want %v", got, want)
		}
	}
	if got := assetFetches.Load(); got != 1 {
		t.Errorf("asset lookups = %d, want 1", got)
	}
	wantAsked := [][]string{{scopeDataset + "/state", connection + "/speed", datasetRid + "/count", datasetRid + "/frame", scopeDataset + "/gone"}}
	if got := metadata.calls(); !reflect.DeepEqual(got, wantAsked) {
		t.Errorf("metadata calls = %v, want %v", got, wantAsked)
	}
	if got := search.searched(); len(got) != 1 || got[0].ExactMatch[0] != "gone" {
		t.Errorf("searches = %+v, want one for the channel without a metadata row", got)
	}
}

// The metadata call has no row for a channel of a derived dataset. Each channel without a row gets
// one exact-match search, and the channels with a row get none.
func TestChannelTypesSearchesChannelsWithoutMetadataRows(t *testing.T) {
	const (
		stored  = "ri.catalog.main.dataset.stored"
		derived = "ri.catalog.main.dataset.derived"
	)
	metadata := &mockChannelMetadata{types: map[string]api.SeriesDataType_Value{stored + "/state": api.SeriesDataType_STRING}}
	search := &recordingSearch{types: map[string]api.SeriesDataType_Value{"mode": api.SeriesDataType_STRING}}
	catalog := newNominalCatalog(nil, search, metadata)
	config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	state := channelKey{source: stored, channel: "state"}
	mode := channelKey{source: derived, channel: "mode"}
	keys := []channelKey{state, mode, {source: derived, channel: "gone"}}
	want := map[channelKey]string{state: ChannelDataTypeString, mode: ChannelDataTypeString}

	for range 2 {
		if got := catalog.ChannelTypes(context.Background(), config, keys); !maps.Equal(got, want) {
			t.Fatalf("ChannelTypes = %v, want %v", got, want)
		}
	}
	if got := len(metadata.calls()); got != 1 {
		t.Errorf("metadata calls = %d, want 1", got)
	}
	got := search.searched()
	slices.SortFunc(got, func(a, b datasourceapi.SearchChannelsRequest) int {
		return strings.Compare(a.ExactMatch[0], b.ExactMatch[0])
	})
	derivedSource := []rids.DataSourceRid{rids.DataSourceRid(rid.MustNew("catalog", "main", "dataset", "derived"))}
	wantSearched := []datasourceapi.SearchChannelsRequest{
		{FuzzySearchText: "gone", ExactMatch: []string{"gone"}, DataSources: derivedSource},
		{FuzzySearchText: "mode", ExactMatch: []string{"mode"}, DataSources: derivedSource},
	}
	if !reflect.DeepEqual(got, wantSearched) {
		t.Errorf("searches = %+v, want %+v", got, wantSearched)
	}
}

// A failed search leaves out its channel and caches the failure briefly, like a failed lookup. The
// other channels of the same lookup keep their types.
func TestChannelTypesCachesFailedSearchBriefly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const derived = "ri.catalog.main.dataset.derived"
		metadata := &mockChannelMetadata{}
		search := &recordingSearch{types: map[string]api.SeriesDataType_Value{"ok": api.SeriesDataType_DOUBLE}, fail: []string{"fail"}}
		catalog := newNominalCatalog(nil, search, metadata)
		config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
		ok := channelKey{source: derived, channel: "ok"}
		keys := []channelKey{ok, {source: derived, channel: "fail"}}
		want := map[channelKey]string{ok: ChannelDataTypeNumeric}

		for range 2 {
			if got := catalog.ChannelTypes(context.Background(), config, keys); !maps.Equal(got, want) {
				t.Fatalf("ChannelTypes = %v, want %v", got, want)
			}
		}
		if got := len(search.searched()); got != 2 {
			t.Fatalf("searches = %d, want 2: the failure must not repeat on the next refresh", got)
		}
		time.Sleep(failedLookupCacheTTL)
		catalog.ChannelTypes(context.Background(), config, keys)
		if got := metadata.calls(); !reflect.DeepEqual(got, [][]string{{derived + "/ok", derived + "/fail"}, {derived + "/fail"}}) {
			t.Errorf("metadata calls = %v, want the failed channel alone looked up again", got)
		}
		if got := search.searched(); len(got) != 3 || got[2].ExactMatch[0] != "fail" {
			t.Errorf("searches = %+v, want one more for the failed channel only", got)
		}
	})
}

// When the asset request fails, the channels of assets already cached still get their types, the
// others are left out, and the lookup does not fail as a whole.
func TestChannelTypesUsesCachedAssetsWhenAssetRequestFails(t *testing.T) {
	const (
		cachedAsset  = "ri.scout.main.asset.cached"
		missingAsset = "ri.scout.main.asset.uncached"
		datasetRid   = "ri.catalog.main.dataset.direct"
		scopeDataset = "ri.catalog.main.dataset.scope"
	)
	scope := []AssetDataScope{{DataScopeName: "default", DataSource: AssetDataSource{Type: "dataset", Dataset: new(scopeDataset)}}}
	backing, _ := newCountingAssetServer(t, map[string]SingleAssetResponse{
		cachedAsset:  {Rid: cachedAsset, DataScopes: scope},
		missingAsset: {Rid: missingAsset, DataScopes: scope},
	}, nil)
	defer backing.Close()
	var down atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			http.Error(w, `{"error":"down"}`, http.StatusServiceUnavailable)
			return
		}
		backing.Config.Handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	metadata := &mockChannelMetadata{types: map[string]api.SeriesDataType_Value{
		scopeDataset + "/state": api.SeriesDataType_STRING,
		datasetRid + "/count":   api.SeriesDataType_INT,
	}}
	catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, metadata)
	config := &models.PluginSettings{BaseUrl: server.URL, Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	if _, err := catalog.FetchAssetByRid(context.Background(), config, cachedAsset); err != nil {
		t.Fatalf("FetchAssetByRid: %v", err)
	}
	down.Store(true)

	cached := channelKey{source: cachedAsset, scope: "default", channel: "state"}
	uncached := channelKey{source: missingAsset, scope: "default", channel: "state"}
	count := channelKey{source: datasetRid, channel: "count"}
	want := map[channelKey]string{cached: ChannelDataTypeString, count: ChannelDataTypeNumeric}
	if got := catalog.ChannelTypes(context.Background(), config, []channelKey{cached, uncached, count}); !maps.Equal(got, want) {
		t.Fatalf("ChannelTypes = %v, want %v", got, want)
	}
	if got := metadata.calls(); !reflect.DeepEqual(got, [][]string{{scopeDataset + "/state", datasetRid + "/count"}}) {
		t.Errorf("metadata calls = %v, want one for the cached asset and the dataset", got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// An asset request that stalls does not use up the lookup's time: the channels of datasets and of
// cached assets still get their types.
func TestChannelTypesLooksUpOtherChannelsWhenAssetRequestStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			cachedAsset  = "ri.scout.main.asset.cached"
			stalledAsset = "ri.scout.main.asset.stalled"
			datasetRid   = "ri.catalog.main.dataset.direct"
			scopeDataset = "ri.catalog.main.dataset.scope"
		)
		var stall atomic.Bool
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if stall.Load() {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			body := fmt.Sprintf(`{%q:{"rid":%q,"dataScopes":[{"dataScopeName":"default","dataSource":{"type":"dataset","dataset":%q}}]}}`, cachedAsset, cachedAsset, scopeDataset)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		metadata := &mockChannelMetadata{types: map[string]api.SeriesDataType_Value{
			scopeDataset + "/state": api.SeriesDataType_STRING,
			datasetRid + "/label":   api.SeriesDataType_STRING,
		}}
		catalog := newNominalCatalog(client, &mockDatasourceService{}, metadata)
		config := &models.PluginSettings{BaseUrl: "http://nominal.test", Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
		if _, err := catalog.FetchAssetByRid(context.Background(), config, cachedAsset); err != nil {
			t.Fatalf("FetchAssetByRid: %v", err)
		}
		stall.Store(true)

		cached := channelKey{source: cachedAsset, scope: "default", channel: "state"}
		label := channelKey{source: datasetRid, channel: "label"}
		keys := []channelKey{cached, label, {source: stalledAsset, scope: "default", channel: "state"}}
		catalog.ChannelTypes(context.Background(), config, keys)
		time.Sleep(40 * time.Second)
		synctest.Wait()

		want := map[channelKey]string{cached: ChannelDataTypeString, label: ChannelDataTypeString}
		if got := catalog.ChannelTypes(context.Background(), config, []channelKey{cached, label}); !maps.Equal(got, want) {
			t.Fatalf("ChannelTypes = %v, want %v", got, want)
		}
	})
}

// staleFirstLookup answers its first call after two seconds without any channel, as if the channels
// were not there yet. Later calls answer at once.
type staleFirstLookup struct {
	mockChannelMetadata
	calls atomic.Int32
}

func (m *staleFirstLookup) BatchGetChannelMetadata(ctx context.Context, token bearertoken.Token, req channelmetadataapi.BatchGetChannelMetadataRequest) (channelmetadataapi.BatchGetChannelMetadataResponse, error) {
	if m.calls.Add(1) == 1 {
		time.Sleep(2 * time.Second)
		return channelmetadataapi.BatchGetChannelMetadataResponse{}, nil
	}
	return m.mockChannelMetadata.BatchGetChannelMetadata(ctx, token, req)
}

// An older lookup that did not find a channel, finishing after a newer one that did, keeps the type.
func TestChannelTypesKeepsFoundTypeWhenOlderLookupMissesIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const datasetRid = "ri.catalog.main.dataset.overlap"
		metadata := &staleFirstLookup{mockChannelMetadata: mockChannelMetadata{types: map[string]api.SeriesDataType_Value{
			datasetRid + "/a": api.SeriesDataType_STRING,
		}}}
		catalog := newNominalCatalog(nil, &mockDatasourceService{}, metadata)
		config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
		a := channelKey{source: datasetRid, channel: "a"}
		b := channelKey{source: datasetRid, channel: "b"}
		c := channelKey{source: datasetRid, channel: "c"}

		go catalog.ChannelTypes(context.Background(), config, []channelKey{a, b})
		synctest.Wait()
		if got := catalog.ChannelTypes(context.Background(), config, []channelKey{a, c})[a]; got != ChannelDataTypeString {
			t.Fatalf("type of a = %q, want %q from the newer lookup", got, ChannelDataTypeString)
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()

		if got := catalog.ChannelTypes(context.Background(), config, []channelKey{a})[a]; got != ChannelDataTypeString {
			t.Errorf("type of a = %q, want %q kept after the older lookup missed it", got, ChannelDataTypeString)
		}
	})
}

func TestAssetCacheTTLReusedAcrossRequests(t *testing.T) {
	assetRid := "ri.scout.main.asset.ttl1"
	dataSourceRid := "ri.scout.main.data-source.ds1"

	server, assetFetches := newCountingAssetServer(t, map[string]SingleAssetResponse{
		assetRid: {
			Rid:   assetRid,
			Title: "Test Asset",
			DataScopes: []AssetDataScope{
				{DataScopeName: "default", DataSource: AssetDataSource{Type: "dataset", Dataset: &dataSourceRid}},
			},
		},
	}, nil)
	defer server.Close()

	metadata := &mockChannelMetadata{types: map[string]api.SeriesDataType_Value{dataSourceRid + "/temperature": api.SeriesDataType_STRING}}
	mockCompute := &mockComputeService{
		batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
			Results: []computeapi.ComputeWithUnitsResult{
				createMockEnumComputeResult("a"),
			},
		},
	}

	ds := withCatalog(&Datasource{
		computeService:     mockCompute,
		channelMetadata:    metadata,
		resourceHTTPClient: server.Client(),
	})

	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}
	makeReq := func() *backend.QueryDataRequest {
		return newQueryRequestForURL(server.URL, []backend.DataQuery{
			{RefID: "A", JSON: mustMarshal(NominalQueryModel{AssetRid: assetRid, Channel: "temperature", DataScopeName: "default"}), TimeRange: timeRange},
		})
	}

	// Two separate QueryData calls should reuse the cached asset.
	if _, err := ds.QueryData(context.Background(), makeReq()); err != nil {
		t.Fatalf("first call: %v", err)
	}
	if _, err := ds.QueryData(context.Background(), makeReq()); err != nil {
		t.Fatalf("second call: %v", err)
	}

	if int(assetFetches.Load()) != 1 {
		t.Errorf("expected 1 asset fetch across 2 QueryData calls (TTL cache), got %d", int(assetFetches.Load()))
	}
}

func TestGetChannelDataType(t *testing.T) {
	tests := []struct {
		dataType  *api.SeriesDataType
		expected  string
		supported bool
	}{
		{nil, "", true},
		{ptrSeriesDataType(api.SeriesDataType_DOUBLE), "numeric", true},
		{ptrSeriesDataType(api.SeriesDataType_INT), "numeric", true},
		{ptrSeriesDataType(api.SeriesDataType_UINT), "numeric", true},
		{ptrSeriesDataType(api.SeriesDataType_STRING), "string", true},
		{ptrSeriesDataType(api.SeriesDataType_LOG), "log", true},
		{ptrSeriesDataType(api.SeriesDataType_STRING_ARRAY), "string_array", false},
		{ptrSeriesDataType(api.SeriesDataType_DOUBLE_ARRAY), "double_array", false},
		{ptrSeriesDataType(api.SeriesDataType_STRUCT), "struct", false},
		{ptrSeriesDataType(api.SeriesDataType_VIDEO), "video", false},
		{ptrSeriesDataType(api.SeriesDataType_SPATIAL), "spatial", false},
		{ptrSeriesDataType(api.SeriesDataType_UNKNOWN), "unknown", false},
		// A type added to the API after this client was generated.
		{ptrSeriesDataType("HYPERCUBE"), "hypercube", false},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			got := getChannelDataType(tt.dataType)
			if got != tt.expected || supportedChannelDataType(got) != tt.supported {
				t.Errorf("getChannelDataType() = %q (supported %v), want %q (supported %v)", got, supportedChannelDataType(got), tt.expected, tt.supported)
			}
		})
	}
}

func ptrSeriesDataType(v api.SeriesDataType_Value) *api.SeriesDataType {
	dt := api.New_SeriesDataType(v)
	return &dt
}

const catalogTestTimeout = 2 * time.Second

type blockingLookup struct {
	arrived     chan struct{}
	release     chan struct{}
	arrivedOnce sync.Once
	releaseOnce sync.Once
	calls       atomic.Int32
}

func newBlockingLookup() *blockingLookup {
	return &blockingLookup{arrived: make(chan struct{}), release: make(chan struct{})}
}

func (b *blockingLookup) block() {
	b.calls.Add(1)
	b.arrivedOnce.Do(func() { close(b.arrived) })
	<-b.release
}

func (b *blockingLookup) unblock() {
	b.releaseOnce.Do(func() { close(b.release) })
}

func waitForTestSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(catalogTestTimeout):
		t.Fatalf("timed out waiting for %s", description)
	}
}

// flightWaitContext reports the moment its caller starts waiting on a flight.
// This assumes ttlCache.get reads ctx.Done() only after DoChan has registered
// the caller, so the first Done() call marks that moment. If get ever reads
// Done() earlier, the probe fires early and the surviving-caller tests report
// an extra backend call.
type flightWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func newFlightWaitContext(ctx context.Context) (*flightWaitContext, <-chan struct{}) {
	waiting := make(chan struct{})
	return &flightWaitContext{Context: ctx, waiting: waiting}, waiting
}

func (c *flightWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

type assetLookupResult struct {
	asset *SingleAssetResponse
	err   error
}

// runSurvivingCallerScenario blocks a first caller on the backend, joins a
// second to the same flight, cancels the first while the backend is still
// blocked, then releases the backend for the survivor.
func runSurvivingCallerScenario(t *testing.T, blocker *blockingLookup, canceledCall, survivorCall func(ctx context.Context)) {
	t.Helper()
	cancelBase, cancel := context.WithCancel(context.Background())
	cancelCtx, cancelWaiting := newFlightWaitContext(cancelBase)
	survivorCtx, survivorWaiting := newFlightWaitContext(context.Background())
	canceledDone := make(chan struct{})
	survivorDone := make(chan struct{})

	go func() {
		canceledCall(cancelCtx)
		close(canceledDone)
	}()
	waitForTestSignal(t, blocker.arrived, "the blocked backend request")
	waitForTestSignal(t, cancelWaiting, "the initiating caller to wait on the flight")

	go func() {
		survivorCall(survivorCtx)
		close(survivorDone)
	}()
	waitForTestSignal(t, survivorWaiting, "the surviving caller to join the flight")

	cancel()
	waitForTestSignal(t, canceledDone, "the canceled caller to return while the backend is blocked")
	blocker.unblock()
	waitForTestSignal(t, survivorDone, "the surviving caller to receive the shared result")
}

func TestNominalCatalogFetchAssetByRidSharesFlightWithSurvivingCaller(t *testing.T) {
	const assetRid = "ri.scout.main.asset.detach"
	blocker := newBlockingLookup()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		blocker.block()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]SingleAssetResponse{
			assetRid: {Rid: assetRid, Title: "Detached"},
		})
	}))
	t.Cleanup(func() {
		blocker.unblock()
		server.Close()
	})

	config := &models.PluginSettings{BaseUrl: server.URL, Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, nil)
	var canceled, survivor assetLookupResult
	runSurvivingCallerScenario(t, blocker,
		func(ctx context.Context) {
			canceled.asset, canceled.err = catalog.FetchAssetByRid(ctx, config, assetRid)
		},
		func(ctx context.Context) {
			survivor.asset, survivor.err = catalog.FetchAssetByRid(ctx, config, assetRid)
		},
	)

	if !errors.Is(canceled.err, context.Canceled) || canceled.asset != nil {
		t.Fatalf("canceled lookup = (%+v, %v), want (nil, context.Canceled)", canceled.asset, canceled.err)
	}
	if survivor.err != nil || survivor.asset == nil || survivor.asset.Title != "Detached" {
		t.Fatalf("surviving lookup = (%+v, %v), want Detached asset", survivor.asset, survivor.err)
	}
	if got := blocker.calls.Load(); got != 1 {
		t.Fatalf("asset backend calls = %d, want 1", got)
	}
}

func TestNominalCatalogFetchAssetsByRidSharesFlightWithSurvivingCaller(t *testing.T) {
	assetRids := []string{"ri.scout.main.asset.b", "ri.scout.main.asset.a"}
	blocker := newBlockingLookup()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		blocker.block()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]SingleAssetResponse{assetRids[0]: {Rid: assetRids[0], Title: "B"}})
	}))
	t.Cleanup(func() {
		blocker.unblock()
		server.Close()
	})

	config := &models.PluginSettings{BaseUrl: server.URL, Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, nil)
	var canceledErr, survivorErr error
	var survivor map[string]SingleAssetResponse
	runSurvivingCallerScenario(t, blocker,
		func(ctx context.Context) { _, canceledErr = catalog.FetchAssetsByRid(ctx, config, assetRids) },
		// The same assets in another order join the same flight.
		func(ctx context.Context) {
			survivor, survivorErr = catalog.FetchAssetsByRid(ctx, config, []string{assetRids[1], assetRids[0]})
		},
	)

	if !errors.Is(canceledErr, context.Canceled) {
		t.Fatalf("canceled lookup error = %v, want context.Canceled", canceledErr)
	}
	if survivorErr != nil || len(survivor) != 1 || survivor[assetRids[0]].Title != "B" {
		t.Fatalf("surviving lookup = (%+v, %v), want asset B", survivor, survivorErr)
	}
	if got := blocker.calls.Load(); got != 1 {
		t.Fatalf("asset backend calls = %d, want 1", got)
	}
}

func TestChannelTypesSharesFlightWithSurvivingCaller(t *testing.T) {
	const datasetRid = "ri.catalog.main.dataset.infercancel"
	blocker := newBlockingLookup()
	t.Cleanup(blocker.unblock)
	metadata := &mockChannelMetadata{
		types: map[string]api.SeriesDataType_Value{datasetRid + "/state": api.SeriesDataType_STRING},
		wait:  func(context.Context) { blocker.block() },
	}
	config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	catalog := newNominalCatalog(nil, &mockDatasourceService{}, metadata)
	key := channelKey{source: datasetRid, channel: "state"}
	var canceled, survivor map[channelKey]string
	runSurvivingCallerScenario(t, blocker,
		func(ctx context.Context) { canceled = catalog.ChannelTypes(ctx, config, []channelKey{key}) },
		func(ctx context.Context) { survivor = catalog.ChannelTypes(ctx, config, []channelKey{key}) },
	)

	if len(canceled) != 0 {
		t.Fatalf("canceled caller types = %v, want none", canceled)
	}
	if survivor[key] != ChannelDataTypeString {
		t.Fatalf("surviving caller types = %v, want %q", survivor, ChannelDataTypeString)
	}
	if got := blocker.calls.Load(); got != 1 {
		t.Fatalf("metadata calls = %d, want 1", got)
	}
}

func TestNominalCatalogFetchAssetByRidSharesFailureAndRetriesAfter(t *testing.T) {
	const assetRid = "ri.scout.main.asset.failshare"
	const callers = 4

	blocker := newBlockingLookup()
	var fetches atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if fetches.Add(1) == 1 {
			blocker.block()
			http.Error(w, `{"error":"upstream down"}`, http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]SingleAssetResponse{assetRid: {Rid: assetRid, Title: "Recovered"}})
	}))
	t.Cleanup(func() {
		blocker.unblock()
		server.Close()
	})

	config := &models.PluginSettings{BaseUrl: server.URL, Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, nil)

	results := make([]assetLookupResult, callers)
	var wg sync.WaitGroup
	for i := range callers {
		ctx, waiting := newFlightWaitContext(context.Background())
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i].asset, results[i].err = catalog.FetchAssetByRid(ctx, config, assetRid)
		}()
		if i == 0 {
			waitForTestSignal(t, blocker.arrived, "the blocked backend request")
		}
		waitForTestSignal(t, waiting, "a caller to join the flight")
	}

	allDone := make(chan struct{})
	go func() { wg.Wait(); close(allDone) }()
	blocker.unblock()
	waitForTestSignal(t, allDone, "every caller to receive the failed shared result")

	for i, got := range results {
		if got.err == nil || got.asset != nil {
			t.Fatalf("caller %d = (%+v, %v), want (nil, error)", i, got.asset, got.err)
		}
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("asset backend calls during failed flight = %d, want 1", got)
	}

	asset, err := catalog.FetchAssetByRid(context.Background(), config, assetRid)
	if err != nil || asset == nil || asset.Title != "Recovered" {
		t.Fatalf("retry after failure = (%+v, %v), want Recovered asset", asset, err)
	}
	if got := fetches.Load(); got != 2 {
		t.Fatalf("asset backend calls after retry = %d, want 2 (the failure must not be cached)", got)
	}
}

func TestNominalCatalogDoesNotDispatchPreCanceledMiss(t *testing.T) {
	tests := []struct {
		name string
		call func(t *testing.T, ctx context.Context, catalog *NominalCatalog, config *models.PluginSettings)
	}{
		{
			name: "asset fetch",
			call: func(t *testing.T, ctx context.Context, catalog *NominalCatalog, config *models.PluginSettings) {
				asset, err := catalog.FetchAssetByRid(ctx, config, "ri.scout.main.asset.canceled")
				if !errors.Is(err, context.Canceled) || asset != nil {
					t.Fatalf("pre-canceled lookup = (%+v, %v), want (nil, context.Canceled)", asset, err)
				}
			},
		},
		{
			name: "channel types",
			call: func(t *testing.T, ctx context.Context, catalog *NominalCatalog, config *models.PluginSettings) {
				key := channelKey{source: "ri.scout.main.asset.canceled", scope: "scope-a", channel: "state"}
				if got := catalog.ChannelTypes(ctx, config, []channelKey{key}); len(got) != 0 {
					t.Fatalf("pre-canceled ChannelTypes = %v, want none", got)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			blocker := newBlockingLookup()
			server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				blocker.block()
			}))
			t.Cleanup(func() {
				blocker.unblock()
				server.Close()
			})
			metadata := &mockChannelMetadata{}
			config := &models.PluginSettings{BaseUrl: server.URL, Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
			catalog := newNominalCatalog(server.Client(), &mockDatasourceService{}, metadata)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			tt.call(t, ctx, catalog, config)

			select {
			case <-blocker.arrived:
				t.Fatal("pre-canceled cache miss dispatched a backend request")
			case <-time.After(100 * time.Millisecond):
			}
			if got := len(metadata.calls()); got != 0 {
				t.Fatalf("metadata calls = %d, want 0", got)
			}
		})
	}
}

func TestChannelTypeCacheKeyKeepsDelimiterNamesDistinct(t *testing.T) {
	config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	a := channelTypeCacheKey(context.Background(), config, channelKey{source: "asset", scope: "scope|x", channel: "chan"})
	b := channelTypeCacheKey(context.Background(), config, channelKey{source: "asset", scope: "scope", channel: "x|chan"})
	c := channelTypeCacheKey(context.Background(), config, channelKey{source: "asset", scope: `scope"|"x`, channel: "chan"})
	d := channelTypeCacheKey(context.Background(), config, channelKey{source: "asset", scope: "scope", channel: `x"|"chan`})
	if a == b || c == d {
		t.Fatalf("cache keys collide across the separator: %q, %q", a, c)
	}
}

func TestAssetSearchQuery(t *testing.T) {
	substring := func(term string) map[string]interface{} {
		return map[string]interface{}{"type": "exactSubstring", "exactSubstring": term}
	}
	for _, tc := range []struct {
		name, searchText string
		want             interface{}
	}{
		{"empty search lists everything", "  ", map[string]interface{}{"type": "searchText", "searchText": ""}},
		{"one word", "engine", substring("engine")},
		{"every word is required", " turbine  north ", map[string]interface{}{"type": "and", "and": []interface{}{substring("turbine"), substring("north")}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := json.Marshal(assetSearchQuery(tc.searchText))
			want, _ := json.Marshal(tc.want)
			if string(got) != string(want) {
				t.Fatalf("query = %s, want %s", got, want)
			}
		})
	}
}
