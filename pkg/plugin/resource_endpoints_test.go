package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/nominal-io/nominal-api-go/api/rids"
	datasourceapi "github.com/nominal-io/nominal-api-go/datasource/api"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	"github.com/nominal-io/nominal-api-go/scout/metadata"
	tagapi "github.com/nominal-io/nominal-api-go/scout/tag/api"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/rid"
)

func TestHandleChannelsSearch(t *testing.T) {
	dsRid := "ri.scout.main.data-source.ds1"

	// Empty results must encode as {"channels":[]}, not {"channels":null}.
	// The frontend tolerates both.
	t.Run("empty results return empty array not null", func(t *testing.T) {
		mockDS := &mockDatasourceService{
			searchChannelsResponse: datasourceapi.SearchChannelsResponse{Results: nil},
		}
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, mockDS)

		body, _ := json.Marshal(map[string]any{"dataSourceRids": []string{dsRid}, "searchText": "no-match"})
		req := &backend.CallResourceRequest{Path: "channels", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)

		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}
		if string(resp.Body) != `{"channels":[]}` {
			t.Errorf("body = %q, want %q", string(resp.Body), `{"channels":[]}`)
		}
	})

	t.Run("maps channel fields into name/dataSource/description/dataType", func(t *testing.T) {
		mockDS := &mockDatasourceService{
			searchChannelsResponse: datasourceapi.SearchChannelsResponse{
				Results: []datasourceapi.ChannelMetadata{
					{Name: api.Channel("temperature"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
				},
			},
		}
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, mockDS)

		body, _ := json.Marshal(map[string]any{"dataSourceRids": []string{dsRid}, "searchText": "temp"})
		req := &backend.CallResourceRequest{Path: "channels", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)

		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result struct {
			Channels []map[string]any `json:"channels"`
		}
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		if len(result.Channels) != 1 {
			t.Fatalf("expected 1 channel, got %d: %v", len(result.Channels), result.Channels)
		}
		ch := result.Channels[0]
		for _, key := range []string{"name", "dataSource", "description", "dataType"} {
			if _, ok := ch[key]; !ok {
				t.Errorf("channel result missing %q key: %v", key, ch)
			}
		}
		if ch["name"] != "temperature" {
			t.Errorf("name = %v, want %q", ch["name"], "temperature")
		}
	})

	t.Run("leaves out channels of a type queries cannot read", func(t *testing.T) {
		source := rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))
		channel := func(name string, dataType api.SeriesDataType_Value) datasourceapi.ChannelMetadata {
			ch := datasourceapi.ChannelMetadata{Name: api.Channel(name), DataSource: source}
			if dataType != "" {
				ch.DataType = ptrSeriesDataType(dataType)
			}
			return ch
		}
		mockDS := &mockDatasourceService{searchChannelsResponse: datasourceapi.SearchChannelsResponse{Results: []datasourceapi.ChannelMetadata{
			channel("speed", api.SeriesDataType_DOUBLE),
			channel("pose", api.SeriesDataType_STRUCT),
			channel("tags", api.SeriesDataType_STRING_ARRAY),
			channel("clip", api.SeriesDataType_VIDEO),
			channel("untyped", ""),
		}}}
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, mockDS)
		body, _ := json.Marshal(map[string]any{"dataSourceRids": []string{dsRid}})
		resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "channels", Method: "POST", Body: body})

		var result channelsSearchResponse
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("status %d, body %s: %v", resp.Status, resp.Body, err)
		}
		var got []string
		for _, ch := range result.Channels {
			got = append(got, ch.Name+":"+ch.DataType)
		}
		if want := []string{"speed:numeric", "pose:struct", "tags:string_array", "untyped:"}; !slices.Equal(got, want) {
			t.Errorf("channels = %v, want %v", got, want)
		}
	})

	t.Run("exactMatch narrows the search to names containing the text", func(t *testing.T) {
		for _, tc := range []struct {
			searchText, wantFuzzy string
			exactMatch            bool
			wantExact             []string
		}{
			{searchText: "temperature", wantFuzzy: "temperature"},
			{searchText: "temperature", wantFuzzy: "temperature", exactMatch: true, wantExact: []string{"temperature"}},
			// Fuzzy scoring would drop a name without ASCII letters or digits.
			{searchText: "温度", wantFuzzy: "", exactMatch: true, wantExact: []string{"温度"}},
		} {
			mockDS := &mockDatasourceService{}
			ds := newTestDatasource("https://api.test.com", &mockAuthService{}, mockDS)
			body, _ := json.Marshal(map[string]any{"dataSourceRids": []string{dsRid}, "searchText": tc.searchText, "exactMatch": tc.exactMatch})
			resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "channels", Method: "POST", Body: body})
			if resp.Status != http.StatusOK {
				t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
			}
			got := mockDS.searchChannelsRequestSnapshot()
			if !slices.Equal(got.ExactMatch, tc.wantExact) || got.FuzzySearchText != tc.wantFuzzy {
				t.Errorf("%q exactMatch=%v: ExactMatch = %v, FuzzySearchText = %q", tc.searchText, tc.exactMatch, got.ExactMatch, got.FuzzySearchText)
			}
		}
	})

	t.Run("rejects non-POST", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})
		req := &backend.CallResourceRequest{Path: "channels", Method: "GET"}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405; body = %s", resp.Status, string(resp.Body))
		}
	})

	t.Run("rejects request with no valid data source RIDs", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})
		body, _ := json.Marshal(map[string]any{"dataSourceRids": []string{"not-a-rid"}, "searchText": "x"})
		req := &backend.CallResourceRequest{Path: "channels", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusBadRequest {
			t.Errorf("status = %d, want 400; body = %s", resp.Status, string(resp.Body))
		}
	})
}

func TestHandleAssetsVariable(t *testing.T) {
	t.Run("returns assets with dataset or connection data sources in text/value format", func(t *testing.T) {
		searchResults := []AssetResponse{
			{
				Results: []AssetSearchResult{
					{
						Rid:   "ri.scout.main.asset.1",
						Title: "Asset With Dataset",
						DataScopes: []AssetDataScope{
							{DataScopeName: "scope1", DataSource: AssetDataSource{Type: "dataset"}},
						},
					},
					{
						Rid:   "ri.scout.main.asset.2",
						Title: "Asset With Connection",
						DataScopes: []AssetDataScope{
							{DataScopeName: "scope2", DataSource: AssetDataSource{Type: "connection"}},
						},
					},
					{
						Rid:   "ri.scout.main.asset.3",
						Title: "Asset With Video Only",
						DataScopes: []AssetDataScope{
							{DataScopeName: "scope3", DataSource: AssetDataSource{Type: "video"}},
						},
					},
				},
			},
		}

		server := newTestAssetServer(t, nil, searchResults)
		defer server.Close()

		ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{})

		req := &backend.CallResourceRequest{Path: "assets", Method: "POST", Body: []byte(`{}`)}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}

		// Dataset and connection assets should be included, video-only excluded
		if len(result) != 2 {
			t.Fatalf("expected 2 assets, got %d: %v", len(result), result)
		}
		resultsByText := map[string]map[string]string{}
		for _, r := range result {
			resultsByText[r["text"]] = r
		}
		if r, ok := resultsByText["Asset With Dataset"]; !ok {
			t.Error("expected Asset With Dataset in results")
		} else if r["value"] != "ri.scout.main.asset.1" {
			t.Errorf("Asset With Dataset value = %q, want %q", r["value"], "ri.scout.main.asset.1")
		}
		if r, ok := resultsByText["Asset With Connection"]; !ok {
			t.Error("expected Asset With Connection in results")
		} else if r["value"] != "ri.scout.main.asset.2" {
			t.Errorf("Asset With Connection value = %q, want %q", r["value"], "ri.scout.main.asset.2")
		}
		if _, ok := resultsByText["Asset With Video Only"]; ok {
			t.Error("video-only asset should be excluded")
		}
	})

	t.Run("respects maxResults", func(t *testing.T) {
		assets := make([]AssetSearchResult, 5)
		for i := range assets {
			assets[i] = AssetSearchResult{
				Rid:   fmt.Sprintf("ri.scout.main.asset.%d", i),
				Title: fmt.Sprintf("Asset %d", i),
				DataScopes: []AssetDataScope{
					{DataScopeName: "ds", DataSource: AssetDataSource{Type: "dataset"}},
				},
			}
		}
		searchResults := []AssetResponse{{Results: assets}}

		server := newTestAssetServer(t, nil, searchResults)
		defer server.Close()

		ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]interface{}{"maxResults": 2})
		req := &backend.CallResourceRequest{Path: "assets", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		if len(result) != 2 {
			t.Errorf("expected 2 results (maxResults), got %d", len(result))
		}
	})

	t.Run("handles empty body with defaults", func(t *testing.T) {
		server := newTestAssetServer(t, nil, []AssetResponse{{Results: nil}})
		defer server.Close()

		ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{})

		req := &backend.CallResourceRequest{Path: "assets", Method: "POST"}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("expected 0 results, got %d", len(result))
		}
	})
}

func TestHandleAssetsVariablePagination(t *testing.T) {
	t.Run("fetches multiple pages and respects maxResults across pages", func(t *testing.T) {
		callCount := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")

			if r.URL.Path != "/scout/v1/search-assets" {
				http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
				return
			}

			var reqBody map[string]interface{}
			json.NewDecoder(r.Body).Decode(&reqBody)
			callCount++

			// Page 1: return a full page with a next page token
			if reqBody["nextPageToken"] == nil || reqBody["nextPageToken"] == "" {
				if reqBody["pageSize"] != float64(1000) {
					t.Errorf("pageSize = %v, want 1000", reqBody["pageSize"])
				}
				results := make([]AssetSearchResult, 1000)
				for i := range results {
					results[i] = AssetSearchResult{
						Rid:   fmt.Sprintf("ri.scout.main.asset.page1-%d", i),
						Title: fmt.Sprintf("Page1 Asset %d", i),
						DataScopes: []AssetDataScope{
							{DataScopeName: "ds", DataSource: AssetDataSource{Type: "dataset"}},
						},
					}
				}
				json.NewEncoder(w).Encode(AssetResponse{Results: results, NextPageToken: "page2token"})
				return
			}

			// Page 2: return 10 more assets with no next page token
			results := make([]AssetSearchResult, 10)
			for i := range results {
				results[i] = AssetSearchResult{
					Rid:   fmt.Sprintf("ri.scout.main.asset.page2-%d", i),
					Title: fmt.Sprintf("Page2 Asset %d", i),
					DataScopes: []AssetDataScope{
						{DataScopeName: "ds", DataSource: AssetDataSource{Type: "dataset"}},
					},
				}
			}
			json.NewEncoder(w).Encode(AssetResponse{Results: results})
		}))
		defer server.Close()

		ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]interface{}{"maxResults": 2000})
		req := &backend.CallResourceRequest{Path: "assets", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}

		if len(result) != 1010 {
			t.Errorf("expected 1010 assets across 2 pages, got %d", len(result))
		}
		if callCount != 2 {
			t.Errorf("expected 2 API calls (2 pages), got %d", callCount)
		}
	})

	t.Run("stops pagination when maxResults is reached", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			var reqBody map[string]interface{}
			if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
				t.Errorf("decode request: %v", err)
			}
			if reqBody["pageSize"] != float64(3) {
				t.Errorf("pageSize = %v, want 3", reqBody["pageSize"])
			}

			// Always return a full page with a next token
			results := make([]AssetSearchResult, 50)
			for i := range results {
				results[i] = AssetSearchResult{
					Rid:   fmt.Sprintf("ri.scout.main.asset.%d", i),
					Title: fmt.Sprintf("Asset %d", i),
					DataScopes: []AssetDataScope{
						{DataScopeName: "ds", DataSource: AssetDataSource{Type: "dataset"}},
					},
				}
			}
			json.NewEncoder(w).Encode(AssetResponse{Results: results, NextPageToken: "next"})
		}))
		defer server.Close()

		ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{})

		// maxResults = 3 should stop after the first page and return only 3
		body, _ := json.Marshal(map[string]interface{}{"maxResults": 3})
		req := &backend.CallResourceRequest{Path: "assets", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}

		if len(result) != 3 {
			t.Errorf("expected 3 results (maxResults cap), got %d", len(result))
		}
	})
}

// --- handleDatascopesVariable tests ---

func TestHandleDatascopesVariable(t *testing.T) {
	assetRid := "ri.scout.main.asset.abc123"
	datasetRid := "ri.scout.main.data-source.ds1"
	connectionRid := "ri.scout.main.data-source.conn1"

	makeAsset := func() map[string]SingleAssetResponse {
		return map[string]SingleAssetResponse{
			assetRid: {
				Rid:   assetRid,
				Title: "Test Asset",
				DataScopes: []AssetDataScope{
					{DataScopeName: "dataset-scope", DataSource: AssetDataSource{Type: "dataset", Dataset: &datasetRid}},
					{DataScopeName: "connection-scope", DataSource: AssetDataSource{Type: "connection", Connection: &connectionRid}},
					{DataScopeName: "video-scope", DataSource: AssetDataSource{Type: "video"}},
				},
			},
		}
	}

	t.Run("returns datascopes for asset in text/value format", func(t *testing.T) {
		server := newTestAssetServer(t, makeAsset(), nil)
		defer server.Close()

		ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid})
		req := &backend.CallResourceRequest{Path: "datascopes", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}

		// Should include dataset and connection scopes, but not video
		if len(result) != 2 {
			t.Fatalf("expected 2 datascopes, got %d: %v", len(result), result)
		}

		names := map[string]bool{}
		for _, r := range result {
			names[r["text"]] = true
			if r["text"] != r["value"] {
				t.Errorf("text and value should match: text=%q, value=%q", r["text"], r["value"])
			}
		}
		if !names["dataset-scope"] {
			t.Error("expected dataset-scope in results")
		}
		if !names["connection-scope"] {
			t.Error("expected connection-scope in results")
		}
	})

	t.Run("missing assetRid returns 400", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]string{})
		req := &backend.CallResourceRequest{Path: "datascopes", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusBadRequest {
			t.Errorf("status = %d, want 400; body = %s", resp.Status, string(resp.Body))
		}
	})

	t.Run("unresolved template variable returns empty array 200", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]string{"assetRid": "$asset"})
		req := &backend.CallResourceRequest{Path: "datascopes", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}
		if string(resp.Body) != "[]" {
			t.Errorf("body = %q, want %q", string(resp.Body), "[]")
		}
	})

	t.Run("unresolved template variable skips settings load", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})
		ds.settings.JSONData = []byte(`{`)

		body, _ := json.Marshal(map[string]string{"assetRid": "$asset"})
		req := &backend.CallResourceRequest{Path: "datascopes", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}
		if string(resp.Body) != "[]" {
			t.Errorf("body = %q, want %q", string(resp.Body), "[]")
		}
	})

	t.Run("asset not found returns empty array 200", func(t *testing.T) {
		// Empty asset map, so the asset is not found.
		server := newTestAssetServer(t, map[string]SingleAssetResponse{}, nil)
		defer server.Close()

		ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]string{"assetRid": "ri.scout.main.asset.nonexistent"})
		req := &backend.CallResourceRequest{Path: "datascopes", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}
		if string(resp.Body) != "[]" {
			t.Errorf("body = %q, want %q", string(resp.Body), "[]")
		}
	})
}

// --- handleChannelVariables tests ---

func TestHandleChannelVariables(t *testing.T) {
	assetRid := "ri.scout.main.asset.ch123"
	datasetRid := "ri.scout.main.data-source.ds1"

	makeAssetWithDS := func() map[string]SingleAssetResponse {
		return map[string]SingleAssetResponse{
			assetRid: {
				Rid:   assetRid,
				Title: "Test Asset",
				DataScopes: []AssetDataScope{
					{DataScopeName: "scope1", DataSource: AssetDataSource{Type: "dataset", Dataset: &datasetRid}},
				},
			},
		}
	}

	t.Run("returns deduplicated channel names", func(t *testing.T) {
		server := newTestAssetServer(t, makeAssetWithDS(), nil)
		defer server.Close()

		mockDS := &mockDatasourceService{
			searchChannelsResponse: datasourceapi.SearchChannelsResponse{
				Results: []datasourceapi.ChannelMetadata{
					{Name: api.Channel("temperature"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
					{Name: api.Channel("pressure"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
					{Name: api.Channel("temperature"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))}, // duplicate
				},
			},
		}

		ds := newTestDatasource(server.URL, &mockAuthService{}, mockDS)

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		if len(result) != 2 {
			t.Fatalf("expected 2 deduplicated channels, got %d: %v", len(result), result)
		}
		if got := mockDS.searchChannelsRequestSnapshot(); got.FuzzySearchText != "" || len(got.ExactMatch) != 0 {
			t.Fatalf("search without text sent FuzzySearchText = %q, ExactMatch = %q", got.FuzzySearchText, got.ExactMatch)
		}

		names := map[string]bool{}
		for _, r := range result {
			names[r["text"]] = true
			if r["text"] != r["value"] {
				t.Errorf("text and value should match: text=%q, value=%q", r["text"], r["value"])
			}
		}
		if !names["temperature"] || !names["pressure"] {
			t.Errorf("expected temperature and pressure, got %v", names)
		}
	})

	t.Run("filters by dataScopeName", func(t *testing.T) {
		twoScopeAsset := map[string]SingleAssetResponse{
			assetRid: {
				Rid:   assetRid,
				Title: "Test Asset",
				DataScopes: []AssetDataScope{
					{DataScopeName: "scope-a", DataSource: AssetDataSource{Type: "dataset", Dataset: &datasetRid}},
					{DataScopeName: "scope-b", DataSource: AssetDataSource{Type: "dataset", Dataset: strPtr("ri.scout.main.data-source.ds2")}},
				},
			},
		}

		server := newTestAssetServer(t, twoScopeAsset, nil)
		defer server.Close()

		mockDS := &mockDatasourceService{
			searchChannelsResponse: datasourceapi.SearchChannelsResponse{
				Results: []datasourceapi.ChannelMetadata{
					{Name: api.Channel("ch1"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
				},
			},
		}

		ds := newTestDatasource(server.URL, &mockAuthService{}, mockDS)

		body, _ := json.Marshal(map[string]interface{}{"assetRid": assetRid, "dataScopeName": "scope-a"})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		request := mockDS.searchChannelsRequestSnapshot()
		if len(request.DataSources) != 1 {
			t.Errorf("expected 1 datasource RID (filtered by scope-a), got %d", len(request.DataSources))
		}
	})

	for _, tc := range []struct {
		name, searchText, wantFuzzy string
		wantExact                   []string
	}{
		{"forwards literal dollar signs to channel search", "$channelSearch", "$channelSearch", []string{"$channelSearch"}},
		{"requires every word of a multi-word channel search", "OSSteal  CPU164", "OSSteal  CPU164", []string{"OSSteal", "CPU164"}},
		{"leaves short-word searches unranked so no match is dropped", "io 01", "", []string{"io", "01"}},
		{"leaves non-ASCII searches unranked so no match is dropped", "温度計測", "", []string{"温度計測"}},
		{"leaves punctuation-heavy searches unranked so no match is dropped", "---- _241", "", []string{"----", "_241"}},
		{"ranks when a word has a 4-character letter or digit run", "engine----rpm", "engine----rpm", []string{"engine----rpm"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newTestAssetServer(t, makeAssetWithDS(), nil)
			defer server.Close()

			mockDS := &mockDatasourceService{
				searchChannelsResponse: datasourceapi.SearchChannelsResponse{
					Results: []datasourceapi.ChannelMetadata{
						{Name: api.Channel("temperature"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
					},
				},
			}

			ds := newTestDatasource(server.URL, &mockAuthService{}, mockDS)

			body, _ := json.Marshal(map[string]string{"assetRid": assetRid, "searchText": tc.searchText})
			req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
			resp := callResourceAndCapture(t, ds, req)
			if resp.Status != http.StatusOK {
				t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
			}
			got := mockDS.searchChannelsRequestSnapshot()
			if got.FuzzySearchText != tc.wantFuzzy || !slices.Equal(got.ExactMatch, tc.wantExact) {
				t.Fatalf("FuzzySearchText = %q, ExactMatch = %q; want %q and %q", got.FuzzySearchText, got.ExactMatch, tc.wantFuzzy, tc.wantExact)
			}
		})
	}

	t.Run("uses connection datasource RID when type is connection", func(t *testing.T) {
		connectionRid := "ri.scout.main.data-source.conn1"
		connAsset := map[string]SingleAssetResponse{
			assetRid: {
				Rid:   assetRid,
				Title: "Connection Asset",
				DataScopes: []AssetDataScope{
					{DataScopeName: "conn-scope", DataSource: AssetDataSource{Type: "connection", Connection: &connectionRid}},
				},
			},
		}

		server := newTestAssetServer(t, connAsset, nil)
		defer server.Close()

		mockDS := &mockDatasourceService{
			searchChannelsResponse: datasourceapi.SearchChannelsResponse{
				Results: []datasourceapi.ChannelMetadata{
					{Name: api.Channel("voltage"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "conn1"))},
				},
			},
		}

		ds := newTestDatasource(server.URL, &mockAuthService{}, mockDS)

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		request := mockDS.searchChannelsRequestSnapshot()
		if len(request.DataSources) != 1 {
			t.Fatalf("expected 1 datasource RID, got %d", len(request.DataSources))
		}
		gotRid := request.DataSources[0].String()
		if gotRid != connectionRid {
			t.Errorf("datasource RID = %q, want %q", gotRid, connectionRid)
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		if len(result) != 1 || result[0]["text"] != "voltage" {
			t.Errorf("expected [{text:voltage, value:voltage}], got %v", result)
		}
	})

	t.Run("missing assetRid returns 400", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]string{})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusBadRequest {
			t.Errorf("status = %d, want 400", resp.Status)
		}
	})

	t.Run("unresolved template variable in assetRid returns empty 200", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]string{"assetRid": "${asset}"})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.Status)
		}
		if string(resp.Body) != "[]" {
			t.Errorf("body = %q, want %q", string(resp.Body), "[]")
		}
	})

	t.Run("unresolved template variable in assetRid skips settings load", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})
		ds.settings.JSONData = []byte(`{`)

		body, _ := json.Marshal(map[string]string{"assetRid": "${asset}"})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}
		if string(resp.Body) != "[]" {
			t.Errorf("body = %q, want %q", string(resp.Body), "[]")
		}
	})

	t.Run("unresolved template variable in dataScopeName returns empty 200", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid, "dataScopeName": "$scope"})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.Status)
		}
		if string(resp.Body) != "[]" {
			t.Errorf("body = %q, want %q", string(resp.Body), "[]")
		}
	})

	t.Run("unresolved template variable in dataScopeName skips settings load", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})
		ds.settings.JSONData = []byte(`{`)

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid, "dataScopeName": "$scope"})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}
		if string(resp.Body) != "[]" {
			t.Errorf("body = %q, want %q", string(resp.Body), "[]")
		}
	})

	t.Run("no datasource RIDs returns empty 200", func(t *testing.T) {
		videoAsset := map[string]SingleAssetResponse{
			assetRid: {
				Rid:   assetRid,
				Title: "Video Asset",
				DataScopes: []AssetDataScope{
					{DataScopeName: "video-scope", DataSource: AssetDataSource{Type: "video"}},
				},
			},
		}

		server := newTestAssetServer(t, videoAsset, nil)
		defer server.Close()

		ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}
		if string(resp.Body) != "[]" {
			t.Errorf("body = %q, want %q", string(resp.Body), "[]")
		}
	})

	t.Run("paginates channel substring search", func(t *testing.T) {
		server := newTestAssetServer(t, makeAssetWithDS(), nil)
		defer server.Close()

		const searchText = "_"
		pageToken := api.Token("page2")
		callCount := 0
		mockDS := &mockDatasourceService{
			searchChannelsFunc: func(ctx context.Context, authHeader bearertoken.Token, req datasourceapi.SearchChannelsRequest) (datasourceapi.SearchChannelsResponse, error) {
				callCount++
				if req.FuzzySearchText != "" || len(req.ExactMatch) != 1 || req.ExactMatch[0] != searchText {
					return datasourceapi.SearchChannelsResponse{}, fmt.Errorf("page %d: expected substring search for %q, got fuzzy %q and exact %q", callCount, searchText, req.FuzzySearchText, req.ExactMatch)
				}
				if callCount == 1 {
					return datasourceapi.SearchChannelsResponse{
						Results: []datasourceapi.ChannelMetadata{
							{Name: api.Channel("ch_1"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
							{Name: api.Channel("ch_2"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
							{Name: api.Channel("ch_3"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
						},
						NextPageToken: &pageToken,
					}, nil
				}
				// Second call: verify token was passed, return final page
				if req.NextPageToken == nil || *req.NextPageToken != pageToken {
					return datasourceapi.SearchChannelsResponse{}, fmt.Errorf("expected page token %q on second call", pageToken)
				}
				return datasourceapi.SearchChannelsResponse{
					Results: []datasourceapi.ChannelMetadata{
						{Name: api.Channel("ch_4"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
						{Name: api.Channel("ch_5"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
					},
				}, nil
			},
		}

		ds := newTestDatasource(server.URL, &mockAuthService{}, mockDS)

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid, "searchText": searchText})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		if len(result) != 5 {
			t.Fatalf("expected 5 channels across 2 pages, got %d: %v", len(result), result)
		}
		if callCount != 2 {
			t.Errorf("expected 2 SearchChannels calls, got %d", callCount)
		}
	})

	t.Run("stops at safety cap", func(t *testing.T) {
		server := newTestAssetServer(t, makeAssetWithDS(), nil)
		defer server.Close()

		pageToken := api.Token("next")
		callCount := 0
		mockDS := &mockDatasourceService{
			searchChannelsFunc: func(ctx context.Context, authHeader bearertoken.Token, req datasourceapi.SearchChannelsRequest) (datasourceapi.SearchChannelsResponse, error) {
				callCount++
				// Always return 1000 channels with a next page token
				channels := make([]datasourceapi.ChannelMetadata, 1000)
				for i := range channels {
					channels[i] = datasourceapi.ChannelMetadata{
						Name:       api.Channel(fmt.Sprintf("ch-%d-%d", callCount, i)),
						DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1")),
					}
				}
				return datasourceapi.SearchChannelsResponse{
					Results:       channels,
					NextPageToken: &pageToken,
				}, nil
			},
		}

		ds := newTestDatasource(server.URL, &mockAuthService{}, mockDS)

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		// 5 pages of 1000 = 5000, which hits the maxChannelVariables cap
		if len(result) != 5000 {
			t.Fatalf("expected 5000 channels (safety cap), got %d", len(result))
		}
		if callCount != 5 {
			t.Errorf("expected 5 SearchChannels calls before cap, got %d", callCount)
		}
	})

	t.Run("deduplicates across pages", func(t *testing.T) {
		server := newTestAssetServer(t, makeAssetWithDS(), nil)
		defer server.Close()

		pageToken := api.Token("page2")
		mockDS := &mockDatasourceService{
			searchChannelsFunc: func(ctx context.Context, authHeader bearertoken.Token, req datasourceapi.SearchChannelsRequest) (datasourceapi.SearchChannelsResponse, error) {
				if req.NextPageToken == nil {
					return datasourceapi.SearchChannelsResponse{
						Results: []datasourceapi.ChannelMetadata{
							{Name: api.Channel("a"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
							{Name: api.Channel("b"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
						},
						NextPageToken: &pageToken,
					}, nil
				}
				return datasourceapi.SearchChannelsResponse{
					Results: []datasourceapi.ChannelMetadata{
						{Name: api.Channel("b"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
						{Name: api.Channel("c"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
					},
				}, nil
			},
		}

		ds := newTestDatasource(server.URL, &mockAuthService{}, mockDS)

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Status, string(resp.Body))
		}

		var result []map[string]string
		if err := json.Unmarshal(resp.Body, &result); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		if len(result) != 3 {
			t.Fatalf("expected 3 unique channels after cross-page dedup, got %d: %v", len(result), result)
		}
	})

	t.Run("error on second page returns error", func(t *testing.T) {
		server := newTestAssetServer(t, makeAssetWithDS(), nil)
		defer server.Close()

		pageToken := api.Token("page2")
		mockDS := &mockDatasourceService{
			searchChannelsFunc: func(ctx context.Context, authHeader bearertoken.Token, req datasourceapi.SearchChannelsRequest) (datasourceapi.SearchChannelsResponse, error) {
				if req.NextPageToken == nil {
					return datasourceapi.SearchChannelsResponse{
						Results: []datasourceapi.ChannelMetadata{
							{Name: api.Channel("ch1"), DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))},
						},
						NextPageToken: &pageToken,
					}, nil
				}
				return datasourceapi.SearchChannelsResponse{}, fmt.Errorf("network error on page 2")
			},
		}

		ds := newTestDatasource(server.URL, &mockAuthService{}, mockDS)

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502; body = %s", resp.Status, string(resp.Body))
		}
	})

	t.Run("asset fetch error keeps asset error message", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/scout/v1/asset/multiple" {
				http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
				return
			}
			http.Error(w, `{"error":"asset lookup failed"}`, http.StatusInternalServerError)
		}))
		defer server.Close()

		ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{})

		body, _ := json.Marshal(map[string]string{"assetRid": assetRid})
		req := &backend.CallResourceRequest{Path: "channelvariables", Method: "POST", Body: body}
		resp := callResourceAndCapture(t, ds, req)
		if resp.Status != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500; body = %s", resp.Status, string(resp.Body))
		}
		if !strings.Contains(string(resp.Body), "Failed to fetch asset") {
			t.Fatalf("body = %s, want Failed to fetch asset", string(resp.Body))
		}
	})
}

func TestVariableAndChannelRoutesPassOnUpstreamStatus(t *testing.T) {
	assetRid := "ri.scout.main.asset.up123"
	datasetRid := "ri.scout.main.data-source.ds1"
	asset := map[string]SingleAssetResponse{
		assetRid: {
			Rid:        assetRid,
			DataScopes: []AssetDataScope{{DataScopeName: "scope1", DataSource: AssetDataSource{Type: "dataset", Dataset: &datasetRid}}},
		},
	}
	assetBody, _ := json.Marshal(map[string]string{"assetRid": assetRid})
	channelsBody, _ := json.Marshal(map[string]any{"dataSourceRids": []string{datasetRid}})

	tests := []struct {
		name        string
		path        string
		body        []byte
		assetStatus int   // status of the asset HTTP endpoints; 0 serves the asset
		channelsErr error // error from the channel search
		wantStatus  int
		wantMessage string
	}{
		{"assets 401", "assets", []byte(`{}`), http.StatusUnauthorized, nil, http.StatusUnauthorized, "Failed to fetch assets"},
		{"datascopes 404", "datascopes", assetBody, http.StatusNotFound, nil, http.StatusNotFound, "Failed to fetch asset"},
		{"channelvariables asset 403", "channelvariables", assetBody, http.StatusForbidden, nil, http.StatusForbidden, "Failed to fetch asset"},
		{"channelvariables search 401", "channelvariables", assetBody, 0, &apiError{Status: http.StatusUnauthorized}, http.StatusUnauthorized, "Channels search failed"},
		{"channels 403", "channels", channelsBody, 0, &apiError{Status: http.StatusForbidden}, http.StatusForbidden, "Channels search failed"},
		{"channels without an answer", "channels", channelsBody, 0, fmt.Errorf("connection reset"), http.StatusBadGateway, "Channels search failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var server *httptest.Server
			if tt.assetStatus == 0 {
				server = newTestAssetServer(t, asset, nil)
			} else {
				server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(tt.assetStatus)
				}))
			}
			defer server.Close()
			ds := newTestDatasource(server.URL, &mockAuthService{}, &mockDatasourceService{searchChannelsError: tt.channelsErr})

			resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: tt.path, Method: http.MethodPost, Body: tt.body})
			if resp.Status != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", resp.Status, tt.wantStatus, string(resp.Body))
			}
			if !strings.Contains(string(resp.Body), tt.wantMessage) {
				t.Fatalf("body = %s, want it to contain %q", string(resp.Body), tt.wantMessage)
			}
		})
	}
}

func strPtr(s string) *string {
	return &s
}

type fakeMetadataService struct {
	metadata.ResourceMetadataServiceClient
	request metadata.SearchMetadataRequest
	labels  []string
	err     error
}

func (f *fakeMetadataService) SearchLabels(_ context.Context, _ bearertoken.Token, req metadata.SearchMetadataRequest) (metadata.SearchLabelsResponse, error) {
	f.request = req
	var out metadata.SearchLabelsResponse
	for _, l := range f.labels {
		out.Labels = append(out.Labels, metadata.LabelWithCount{Label: api.Label(l), DocumentCount: 1})
	}
	return out, f.err
}

func TestHandleEventLabels(t *testing.T) {
	tests := []struct {
		name          string
		body          string
		wantSearch    *string
		withWorkspace bool
	}{
		{"query is trimmed and passed as search text", `{"q":" valv "}`, new("valv"), false},
		{"blank query sends no search text", `{"q":" "}`, nil, false},
		{"missing query sends no search text", `{}`, nil, false},
		{"configured workspace scopes the search", `{}`, nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeMetadataService{labels: []string{"valve", "valves"}}
			ds := newTestDatasource("https://api.test.com", nil, nil)
			ds.metadataService = fake
			workspace := sqlTestWorkspaceRid(t)
			if tt.withWorkspace {
				ds.workspaceRid = &workspace
			}
			resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "event-labels", Body: []byte(tt.body), Method: "POST"})

			if resp.Status != http.StatusOK || string(resp.Body) != `{"labels":["valve","valves"]}` {
				t.Fatalf("status = %d, body = %s", resp.Status, resp.Body)
			}
			got := fake.request
			if (got.SearchText == nil) != (tt.wantSearch == nil) || (got.SearchText != nil && *got.SearchText != *tt.wantSearch) {
				t.Errorf("searchText = %v, want %v", got.SearchText, tt.wantSearch)
			}
			if (got.Workspaces != nil) != tt.withWorkspace || (got.Workspaces != nil && !slices.Equal(*got.Workspaces, []rids.WorkspaceRid{workspace})) {
				t.Errorf("workspaces = %v, want scoped: %v", got.Workspaces, tt.withWorkspace)
			}
		})
	}

	t.Run("searches event labels by usage, most used first", func(t *testing.T) {
		fake := &fakeMetadataService{}
		ds := newTestDatasource("https://api.test.com", nil, nil)
		ds.metadataService = fake
		resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "event-labels", Method: "POST"})
		if string(resp.Body) != `{"labels":[]}` {
			t.Errorf("body = %s, want an empty labels array", resp.Body)
		}
		got := fake.request
		if got.ResourceTypes == nil || len(*got.ResourceTypes) != 1 || (*got.ResourceTypes)[0].Value() != metadata.ResourceType_EVENT {
			t.Errorf("resourceTypes = %v, want [EVENT]", got.ResourceTypes)
		}
		if got.PageSize == nil || got.SortBy.Value() != metadata.MetadataSortField_USAGE_COUNT || got.Descending == nil || !*got.Descending {
			t.Errorf("pageSize/sortBy/descending = %v/%v/%v", got.PageSize, got.SortBy, got.Descending)
		}
	})

	t.Run("upstream error status is passed through", func(t *testing.T) {
		ds := newTestDatasource("https://api.test.com", nil, nil)
		ds.metadataService = &fakeMetadataService{err: conjureHTTP401NoBody(t)}
		resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "event-labels", Method: "POST"})
		if resp.Status != http.StatusUnauthorized {
			t.Errorf("status = %d, want 401", resp.Status)
		}
	})
}

func callTagRoute(t *testing.T, fake *fakeTagSearchService, path string, body map[string]any) (int, tagSearchResponse) {
	t.Helper()
	ds := newTestDatasource("https://api.test.com", nil, nil)
	ds.tagSearchService = fake
	resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: path, Method: "POST", Body: mustMarshal(body)})
	var out tagSearchResponse
	_ = json.Unmarshal(resp.Body, &out)
	return resp.Status, out
}

// datasetSources returns n sources whose request ids are "0" to "n-1".
func datasetSources(n int) []tagSearchSource {
	sources := make([]tagSearchSource, n)
	for i := range sources {
		sources[i] = tagSearchSource{DatasetRid: fmt.Sprintf("ri.catalog.main.dataset.%d", i)}
	}
	return sources
}

// valuesByID answers a values request with one page per requested id, taken from pages[id][n] where n is
// the id's page token, with a next token while later pages remain.
func valuesByID(pages map[string][][]string) func(tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error) {
	return func(req tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error) {
		resp := tagapi.BatchGetAvailableTagValuesResponse{
			Results: map[string][]api.TagValue{}, NextPageTokens: map[string]api.TagValue{},
		}
		for id := range req.Requests {
			n, _ := strconv.Atoi(string(req.PageTokens[id]))
			for _, v := range pages[id][n] {
				resp.Results[id] = append(resp.Results[id], api.TagValue(v))
			}
			if n+1 < len(pages[id]) {
				resp.NextPageTokens[id] = api.TagValue(strconv.Itoa(n + 1))
			}
		}
		return resp, nil
	}
}

func TestHandleTagSearchRequest(t *testing.T) {
	const fromMs, toMs = 1_700_000_000_000, 1_700_000_060_500
	complete := TagFilter{Key: "site", Operator: tagOpIn, Values: []string{"a", "b"}}
	excluded := TagFilter{Key: "mode", Operator: tagOpNotIn, Values: []string{"test"}}
	leftOut := []TagFilter{
		{Key: "", Operator: tagOpIn, Values: []string{"x"}},
		{Key: "unit", Operator: tagOpIn},
		{Key: "unit", Operator: ">=", Values: []string{"u"}},
		{Key: "unit", Operator: tagOpRegex, Values: []string{"u.*"}},
		{Key: "${unit}", Operator: tagOpIn, Values: []string{"u"}},
	}
	rows := append([]TagFilter{complete}, leftOut...)
	rows = append(rows, excluded)
	asset := tagSearchSource{AssetRid: "ri.scout.main.asset.1", DataScopeName: "primary"}
	dataset := tagSearchSource{DatasetRid: "ri.catalog.main.dataset.1"}
	run := tagSearchSource{RunRid: "ri.scout.main.run.1", DataScopeName: "primary"}

	tests := []struct {
		name string
		body map[string]any
		// want are the datasets both lists are read from, by request id.
		want map[string]NominalQueryModel
	}{
		{
			"asset scope with cascade rows",
			map[string]any{"sources": []tagSearchSource{asset}, "channel": "temp", "tagFilters": rows},
			map[string]NominalQueryModel{"0": {AssetRid: asset.AssetRid, DataScopeName: "primary", TagFilters: []TagFilter{complete, excluded}}},
		},
		{
			"asset and dataset",
			map[string]any{"sources": []tagSearchSource{asset, dataset, {DatasetRid: "$dataset"}, {AssetRid: "ri.scout.main.asset.2"}}, "tagFilters": []TagFilter{complete}},
			map[string]NominalQueryModel{
				"0": {AssetRid: asset.AssetRid, DataScopeName: "primary", TagFilters: []TagFilter{complete}},
				"1": {DatasetRid: dataset.DatasetRid, TagFilters: []TagFilter{complete}},
			},
		},
		{
			"a run is a source when it has a data scope",
			map[string]any{"sources": []tagSearchSource{run, {RunRid: "ri.scout.main.run.2"}}, "tagFilters": []TagFilter{complete}},
			map[string]NominalQueryModel{"0": {RunRid: run.RunRid, DataScopeName: "primary", TagFilters: []TagFilter{complete}}},
		},
	}
	for _, tt := range tests {
		for _, route := range []string{"tag-keys", "tag-values"} {
			t.Run(tt.name+" "+route, func(t *testing.T) {
				fake := &fakeTagSearchService{
					keys: func(tagapi.BatchGetAvailableTagKeysRequest) (tagapi.BatchGetAvailableTagKeysResponse, error) {
						return tagapi.BatchGetAvailableTagKeysResponse{}, nil
					},
					values: func(tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error) {
						return tagapi.BatchGetAvailableTagValuesResponse{}, nil
					},
				}
				body := map[string]any{"key": "site", "from": fromMs, "to": toMs}
				for k, v := range tt.body {
					body[k] = v
				}
				if status, got := callTagRoute(t, fake, route, body); status != http.StatusOK || got.TotalSources != len(tt.want) {
					t.Fatalf("status = %d, totalSources = %d; want 200 and %d", status, got.TotalSources, len(tt.want))
				}

				scopes := map[string]computeapi1.Dataset{}
				var filters tagapi.TagSearchFilters
				var pageSize *int
				if route == "tag-keys" {
					got := fake.keyRequests[0]
					for id, e := range got.Requests {
						scopes[id] = e.Scope
					}
					filters, pageSize = got.Filters, got.PageSize
				} else {
					got := fake.valRequests[0]
					for id, e := range got.Requests {
						scopes[id] = e.Scope
					}
					filters, pageSize = got.Filters, got.PageSize
					if got.TagName != "site" {
						t.Errorf("tagName = %q, want site", got.TagName)
					}
				}
				if len(scopes) != len(tt.want) {
					t.Errorf("searched %d sources, want %d", len(scopes), len(tt.want))
				}
				for id, want := range tt.want {
					if !reflect.DeepEqual(scopes[id], buildDataset(want)) {
						t.Errorf("scope %s = %+v, want the query's dataset for %+v", id, scopes[id], want)
					}
				}
				if filters.Range.Start.Seconds != 1_700_000_000 || filters.Range.End.Seconds != 1_700_000_060 || filters.Range.End.Nanos != 500_000_000 {
					t.Errorf("range = %+v", filters.Range)
				}
				wantChannel, _ := tt.body["channel"].(string)
				if (filters.Channel == nil && wantChannel != "") || (filters.Channel != nil && string(*filters.Channel) != wantChannel) {
					t.Errorf("channel = %v, want %q", filters.Channel, wantChannel)
				}
				if pageSize == nil || *pageSize != tagSearchPageSize {
					t.Errorf("pageSize = %v, want %d", pageSize, tagSearchPageSize)
				}
			})
		}
	}
}

func TestHandleTagValuesPaging(t *testing.T) {
	pageOf := func(from, n int) []string {
		page := make([]string, n)
		for i := range page {
			page[i] = fmt.Sprintf("v%05d", from+i)
		}
		return page
	}
	// endless gives every page tagSearchPageSize new values, for as many pages as the cap needs and one more.
	endless := make([][]string, tagSearchMaxResults/tagSearchPageSize+1)
	for i := range endless {
		endless[i] = pageOf(i*tagSearchPageSize, tagSearchPageSize)
	}
	tests := []struct {
		name       string
		sources    int
		pages      map[string][][]string
		wantCalls  int
		wantValues int
		// wantLastIDs is how many sources the last request still asks about.
		wantLastIDs int
	}{
		{"stops at the last page", 1, map[string][][]string{"0": {pageOf(0, 3), pageOf(3, 3), pageOf(6, 3)}}, 3, 9, 1},
		{"drops finished sources from later requests", 2,
			map[string][][]string{"0": {pageOf(0, 2), pageOf(2, 2), pageOf(4, 2)}, "1": {pageOf(100, 2)}}, 3, 8, 1},
		{"counts a shared value once", 2, map[string][][]string{"0": {{"a", "b"}}, "1": {{"b", "c"}}}, 1, 3, 2},
		{"stops at the cap while pages remain", 1, map[string][][]string{"0": endless}, tagSearchMaxResults / tagSearchPageSize, tagSearchMaxResults, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeTagSearchService{values: valuesByID(tt.pages)}
			status, got := callTagRoute(t, fake, "tag-values", map[string]any{"sources": datasetSources(tt.sources), "key": "site", "from": 1, "to": 2})
			if status != http.StatusOK || len(got.Values) != tt.wantValues || len(fake.valRequests) != tt.wantCalls {
				t.Errorf("status = %d, values = %d, calls = %d; want %d values, %d calls",
					status, len(got.Values), len(fake.valRequests), tt.wantValues, tt.wantCalls)
			}
			if last := fake.valRequests[len(fake.valRequests)-1]; len(last.Requests) != tt.wantLastIDs {
				t.Errorf("last request asks about %d sources, want %d", len(last.Requests), tt.wantLastIDs)
			}
		})
	}
}

func TestHandleTagSearchBatches(t *testing.T) {
	fake := &fakeTagSearchService{keys: func(req tagapi.BatchGetAvailableTagKeysRequest) (tagapi.BatchGetAvailableTagKeysResponse, error) {
		resp := tagapi.BatchGetAvailableTagKeysResponse{Results: map[string][]api.TagName{}}
		for id := range req.Requests {
			resp.Results[id] = []api.TagName{"site", api.TagName("key" + id)}
		}
		return resp, nil
	}}
	status, got := callTagRoute(t, fake, "tag-keys", map[string]any{"sources": datasetSources(101), "from": 1, "to": 2})
	var sizes []int
	for _, req := range fake.keyRequests {
		sizes = append(sizes, len(req.Requests))
	}
	slices.Sort(sizes)
	if status != http.StatusOK || !slices.Equal(sizes, []int{1, tagSearchBatchSize}) {
		t.Fatalf("status = %d, call sizes = %v; want 200 and calls of 1 and 100 sources", status, sizes)
	}
	if got.TotalSources != 101 || got.FailedSources != 0 || len(got.Values) != 102 {
		t.Errorf("response has %d values, %d of %d sources failed; want 102 values and no failures", len(got.Values), got.FailedSources, got.TotalSources)
	}
}

func TestHandleTagSearchFailures(t *testing.T) {
	// failing makes any request that includes one of the source ids fail with status, like a batch
	// with an unreadable scope.
	failing := func(status int, bad []string) func(tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error) {
		return func(req tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error) {
			for id := range req.Requests {
				if slices.Contains(bad, id) {
					return tagapi.BatchGetAvailableTagValuesResponse{}, &apiError{Status: status, ErrorName: "scope " + id + " cannot be read"}
				}
			}
			resp := tagapi.BatchGetAvailableTagValuesResponse{Results: map[string][]api.TagValue{}}
			for id := range req.Requests {
				resp.Results[id] = []api.TagValue{api.TagValue("v" + id)}
			}
			return resp, nil
		}
	}
	ids := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = strconv.Itoa(i)
		}
		return out
	}
	const forbidden = http.StatusForbidden
	tests := []struct {
		name       string
		sources    int
		status     int
		bad        []string
		wantStatus int
		wantValues []string
		wantFailed int
		wantCalls  int
	}{
		{"one unreadable source among several", 4, forbidden, []string{"2"}, http.StatusOK, []string{"v0", "v1", "v3"}, 1, 5},
		{"two unreadable sources", 5, forbidden, []string{"1", "3"}, http.StatusOK, []string{"v0", "v2", "v4"}, 2, 9},
		{"the only source is unreadable", 1, forbidden, []string{"0"}, forbidden, nil, 1, 1},
		{"every source is unreadable", 3, forbidden, []string{"0", "1", "2"}, forbidden, nil, 3, 5},
		{"an error every call hits is not split", 4, http.StatusUnauthorized, ids(4), http.StatusUnauthorized, nil, 4, 1},
		{"the split budget runs out", 40, forbidden, ids(40), forbidden, nil, 40, tagSearchSplitBudget},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeTagSearchService{values: failing(tt.status, tt.bad)}
			status, got := callTagRoute(t, fake, "tag-values", map[string]any{"sources": datasetSources(tt.sources), "key": "site", "from": 1, "to": 2})
			if status != tt.wantStatus || len(fake.valRequests) != tt.wantCalls {
				t.Errorf("status = %d, calls = %d; want %d, %d", status, len(fake.valRequests), tt.wantStatus, tt.wantCalls)
			}
			if tt.wantStatus != http.StatusOK {
				return
			}
			slices.Sort(got.Values)
			if !slices.Equal(got.Values, tt.wantValues) || got.FailedSources != tt.wantFailed || got.TotalSources != tt.sources || got.Error == "" {
				t.Errorf("response = %+v, want values %v with %d of %d sources failed and an error", got, tt.wantValues, tt.wantFailed, tt.sources)
			}
		})
	}
}

func TestHandleTagSearchCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fake := &fakeTagSearchService{values: func(tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error) {
		cancel()
		return tagapi.BatchGetAvailableTagValuesResponse{}, context.Canceled
	}}
	ds := newTestDatasource("https://api.test.com", nil, nil)
	ds.tagSearchService = fake
	body := mustMarshal(map[string]any{"sources": datasetSources(5), "key": "site", "from": 1, "to": 2})
	status := callResourceWithContext(t, ctx, ds, &backend.CallResourceRequest{Path: "tag-values", Method: "POST", Body: body}).Status
	if status != http.StatusBadGateway || len(fake.valRequests) != 1 {
		t.Errorf("status = %d, calls = %d; want an error after one call, with no per-source retries", status, len(fake.valRequests))
	}
}

func TestHandleTagSearchWithoutASearchableSource(t *testing.T) {
	const ok, bad = http.StatusOK, http.StatusBadRequest
	dataset := []tagSearchSource{{DatasetRid: "ri.catalog.main.dataset.1"}}
	// Rows that expect 200 get a time range; a 400 row sets its own.
	tests := []struct {
		name       string
		path       string
		body       map[string]any
		wantStatus int
	}{
		{"leftover variable in the asset RID", "tag-keys", map[string]any{"sources": []tagSearchSource{{AssetRid: "$asset", DataScopeName: "primary"}}}, ok},
		{"leftover variable in the scope", "tag-keys", map[string]any{"sources": []tagSearchSource{{AssetRid: "ri.scout.main.asset.1", DataScopeName: "${scope}"}}}, ok},
		{"leftover variable in the dataset", "tag-values", map[string]any{"sources": []tagSearchSource{{DatasetRid: "$dataset"}}, "key": "site"}, ok},
		{"leftover variable in the key", "tag-values", map[string]any{"sources": dataset, "key": "$key"}, ok},
		{"leftover variable in the channel", "tag-keys", map[string]any{"sources": dataset, "channel": "$channel"}, ok},
		{"nothing set", "tag-keys", map[string]any{}, ok},
		{"asset without a scope", "tag-keys", map[string]any{"sources": []tagSearchSource{{AssetRid: "ri.scout.main.asset.1"}}}, ok},
		{"rows with no common value", "tag-keys", map[string]any{"sources": dataset, "tagFilters": []TagFilter{{"site", "=", []string{"a"}}, {"site", "=", []string{"b"}}}}, ok},
		{"rows that exclude every allowed value", "tag-values", map[string]any{"sources": dataset, "key": "mode", "tagFilters": []TagFilter{{"site", "=", []string{"a"}}, {"site", "!=", []string{"a"}}}}, ok},
		{"typed scope that contradicts the asset's", "tag-keys", map[string]any{"sources": []tagSearchSource{{AssetRid: "ri.scout.main.asset.1", DataScopeName: "primary"}}, "tagFilters": []TagFilter{{"DATA_SCOPE", "=", []string{"other"}}}}, ok},
		{"typed asset that contradicts the query's", "tag-keys", map[string]any{"sources": []tagSearchSource{{AssetRid: "ri.scout.main.asset.1", DataScopeName: "primary"}}, "tagFilters": []TagFilter{{"ASSET_RID", "!=", []string{"ri.scout.main.asset.1"}}}}, ok},
		{"values without a key", "tag-values", map[string]any{"sources": dataset, "from": 1, "to": 2}, bad},
		{"missing range", "tag-keys", map[string]any{"sources": dataset}, bad},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeTagSearchService{}
			if tt.wantStatus == ok {
				tt.body["from"], tt.body["to"] = 1, 2
			}
			status, got := callTagRoute(t, fake, tt.path, tt.body)
			if status != tt.wantStatus || (status == ok && (got.Values == nil || len(got.Values) != 0)) {
				t.Errorf("status = %d, response = %+v, want status %d and an empty list for 200", status, got, tt.wantStatus)
			}
			if len(fake.keyRequests)+len(fake.valRequests) != 0 {
				t.Error("tag search was called")
			}
		})
	}
}

func TestHandleTagSearchRangeFromTheEpoch(t *testing.T) {
	fake := &fakeTagSearchService{keys: func(tagapi.BatchGetAvailableTagKeysRequest) (tagapi.BatchGetAvailableTagKeysResponse, error) {
		return tagapi.BatchGetAvailableTagKeysResponse{Results: map[string][]api.TagName{"0": {"site"}}}, nil
	}}
	status, got := callTagRoute(t, fake, "tag-keys", map[string]any{"sources": datasetSources(1), "from": 0, "to": 2})
	if status != http.StatusOK || !reflect.DeepEqual(got.Values, []string{"site"}) {
		t.Errorf("status = %d, values = %v; want 200 and [site]", status, got.Values)
	}
}
