package plugin

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	authapi "github.com/nominal-io/nominal-api-go/authentication/api"
	"github.com/palantir/pkg/rid"
)

// ============================================================================
// CallResource routing tests (new routes only)
// ============================================================================

func TestCallResourceRouting(t *testing.T) {
	mockAuth := &mockAuthService{
		getMyProfileResponse: authapi.UserV2{
			Rid:         authapi.UserRid(rid.MustNew("user", "test", "user", "user123")),
			DisplayName: "Test User",
		},
	}

	// Create a test server that acts as the Nominal API proxy target
	proxyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"proxied": "true", "path": r.URL.Path})
	}))
	defer proxyServer.Close()

	ds := newTestDatasource(proxyServer.URL, mockAuth, &mockDatasourceService{})

	tests := []struct {
		name           string
		path           string
		method         string
		body           []byte
		expectStatus   int
		expectContains string
	}{
		{
			name:         "routes /assets",
			path:         "assets",
			method:       "POST",
			body:         []byte(`{}`),
			expectStatus: http.StatusOK,
		},
		{
			name:         "routes /datascopes without assetRid",
			path:         "datascopes",
			method:       "POST",
			body:         []byte(`{}`),
			expectStatus: http.StatusBadRequest,
		},
		{
			name:         "routes /channelvariables without assetRid",
			path:         "channelvariables",
			method:       "POST",
			body:         []byte(`{}`),
			expectStatus: http.StatusBadRequest,
		},
		{
			name:         "GET /assets returns 405",
			path:         "assets",
			method:       "GET",
			expectStatus: http.StatusMethodNotAllowed,
		},
		{
			name:         "GET /datascopes returns 405",
			path:         "datascopes",
			method:       "GET",
			expectStatus: http.StatusMethodNotAllowed,
		},
		{
			name:         "GET /channelvariables returns 405",
			path:         "channelvariables",
			method:       "GET",
			expectStatus: http.StatusMethodNotAllowed,
		},
		{
			name:         "POST /assets with invalid body returns 400",
			path:         "assets",
			method:       "POST",
			body:         []byte(`not json`),
			expectStatus: http.StatusBadRequest,
		},
		// GET 405: channels is only covered here, plus the leading-slash variants of each route.
		{
			name:         "GET /channels returns 405",
			path:         "channels",
			method:       "GET",
			expectStatus: http.StatusMethodNotAllowed,
		},
		{
			name:         "GET /channels with slash returns 405",
			path:         "/channels",
			method:       "GET",
			expectStatus: http.StatusMethodNotAllowed,
		},
		{
			name:         "GET /assets with slash returns 405",
			path:         "/assets",
			method:       "GET",
			expectStatus: http.StatusMethodNotAllowed,
		},
		{
			name:         "GET /datascopes with slash returns 405",
			path:         "/datascopes",
			method:       "GET",
			expectStatus: http.StatusMethodNotAllowed,
		},
		{
			name:         "GET /channelvariables with slash returns 405",
			path:         "/channelvariables",
			method:       "GET",
			expectStatus: http.StatusMethodNotAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &backend.CallResourceRequest{
				Path:   tt.path,
				Method: tt.method,
				Body:   tt.body,
			}
			resp := callResourceAndCapture(t, ds, req)
			if resp.Status != tt.expectStatus {
				t.Errorf("status = %d, want %d; body = %s", resp.Status, tt.expectStatus, string(resp.Body))
			}
			if tt.expectContains != "" && !strings.Contains(string(resp.Body), tt.expectContains) {
				t.Errorf("body %q does not contain %q", string(resp.Body), tt.expectContains)
			}
		})
	}
}

func TestSettingsLoadFailureUsesJSONResponse(t *testing.T) {
	ds := newTestDatasource("https://api.test.com", &mockAuthService{}, &mockDatasourceService{})
	ds.settings.JSONData = []byte(`{`)

	req := &backend.CallResourceRequest{
		Path:   "assets-by-rid",
		Method: http.MethodPost,
		Body:   []byte(`["ri.scout.test.asset.a"]`),
	}

	var captured *backend.CallResourceResponse
	sender := backend.CallResourceResponseSenderFunc(func(resp *backend.CallResourceResponse) error {
		captured = resp
		return nil
	})

	err := ds.CallResource(context.Background(), req, sender)
	if err != nil {
		t.Fatalf("CallResource returned error: %v", err)
	}
	if captured == nil {
		t.Fatal("CallResource did not send a response")
	}
	if captured.Status != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body = %s", captured.Status, string(captured.Body))
	}
	if got := captured.Headers["Content-Type"]; len(got) != 1 || got[0] != "application/json" {
		t.Fatalf("Content-Type header = %v, want [application/json]", got)
	}
	if !strings.Contains(string(captured.Body), "Failed to load settings") {
		t.Fatalf("body = %s, want Failed to load settings", string(captured.Body))
	}
}

func TestCallResourceRejectsBadRequests(t *testing.T) {
	upstreamHits := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits++
		w.Write([]byte(`{}`))
	}))
	defer upstream.Close()
	ds := newTestDatasource(upstream.URL, &mockAuthService{}, &mockDatasourceService{})

	tests := []struct {
		name       string
		path       string
		method     string
		body       string
		wantStatus int
	}{
		{"unrouted path", "scout/v1/raw", http.MethodPost, `{}`, http.StatusNotFound},
		{"nominal prefix", "nominal/scout/v1/search-assets", http.MethodPost, `{}`, http.StatusNotFound},
		{"dot segments", "scout/v1/search-assets/../../authentication/api/v2/my/profile", http.MethodPost, `{}`, http.StatusNotFound},
		{"GET search-assets", "search-assets", http.MethodGet, ``, http.StatusMethodNotAllowed},
		{"DELETE assets-by-rid", "assets-by-rid", http.MethodDelete, ``, http.StatusMethodNotAllowed},
		{"GET event-labels", "event-labels", http.MethodGet, ``, http.StatusMethodNotAllowed},
		{"assets-by-rid with object body", "assets-by-rid", http.MethodPost, `{}`, http.StatusBadRequest},
		{"assets-by-rid with null body", "assets-by-rid", http.MethodPost, `null`, http.StatusBadRequest},
		{"assets-by-rid with empty array", "assets-by-rid", http.MethodPost, `[]`, http.StatusBadRequest},
		{"assets-by-rid with malformed rid", "assets-by-rid", http.MethodPost, `["not-a-rid"]`, http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: tt.path, Method: tt.method, Body: []byte(tt.body)})
			if resp.Status != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", resp.Status, tt.wantStatus, string(resp.Body))
			}
		})
	}
	if upstreamHits != 0 {
		t.Fatalf("upstream was called %d times for rejected requests", upstreamHits)
	}
}

// The picker search sends the text to Nominal as a searchText query, best match first, with a fixed
// page size, and replies with only the asset fields the editor reads. Browser tabs still running the
// previous frontend send the text under query.
func TestSearchAssetsRoute(t *testing.T) {
	datasetRid := "ri.catalog.main.dataset.d1"
	asset := assetItem{
		Rid:        "ri.scout.main.asset.a1",
		Title:      "Test Stand",
		DataScopes: []AssetDataScope{{DataScopeName: "primary", DataSource: AssetDataSource{Type: "dataset", Dataset: &datasetRid}}},
	}
	upstreamAsset := assetJSON(asset)
	upstreamAsset["description"] = "not returned"
	upstreamAsset["properties"] = map[string]string{"site": "north"}
	wantReply := `{"results":[{"rid":"ri.scout.main.asset.a1","title":"Test Stand","labels":[],` +
		`"dataScopes":[{"dataScopeName":"primary","dataSource":{"type":"dataset","dataset":"ri.catalog.main.dataset.d1"}}]}]}`
	wantRequest := `{"pageSize":50,"query":{"searchText":"test stand","type":"searchText"},"sort":{"field":"RELEVANCE","isDescending":true}}`

	for _, tc := range []struct{ name, path, body string }{
		{"text", "search-assets", `{"searchText":"test stand"}`},
		{"previous frontend body", "search-assets", `{"query":{"type":"searchText","searchText":"test stand"},"sort":{"field":"CREATED_AT","isDescending":false},"pageSize":10000}`},
		{"previous route name", "scout/v1/search-assets", `{"searchText":"test stand"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotPath, gotAuth, gotRequest string
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body any
				_ = json.NewDecoder(r.Body).Decode(&body)
				raw, _ := json.Marshal(body)
				gotPath, gotAuth, gotRequest = r.URL.Path, r.Header.Get("Authorization"), string(raw)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{upstreamAsset}})
			}))
			defer upstream.Close()
			ds := newTestDatasource(upstream.URL, &mockAuthService{}, &mockDatasourceService{})

			resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: tc.path, Method: http.MethodPost, Body: []byte(tc.body)})
			if resp.Status != http.StatusOK || string(resp.Body) != wantReply {
				t.Fatalf("reply = %d %s, want 200 %s", resp.Status, resp.Body, wantReply)
			}
			if gotPath != "/scout/v1/search-assets" || gotRequest != wantRequest || gotAuth != "Bearer test-api-key" {
				t.Fatalf("upstream got %s %s (auth %q), want %s with the data source API key", gotPath, gotRequest, gotAuth, wantRequest)
			}
		})
	}
}

// The RID lookup keeps its contract: a RID array in, assets by RID out, and Nominal's error status
// passed on.
func TestAssetsByRidRoute(t *testing.T) {
	const assetRid = "ri.scout.main.asset.a1"
	found := `{"` + assetRid + `":{"rid":"` + assetRid + `","title":"A","labels":["l1"],"dataScopes":[]}}`
	for _, tc := range []struct {
		name, path     string
		upstreamStatus int
		upstreamBody   string
		wantStatus     int
		wantBody       string
	}{
		{"found", "/assets-by-rid", http.StatusOK, found, http.StatusOK, found},
		{"previous route name", "scout/v1/asset/multiple", http.StatusOK, `{}`, http.StatusOK, `{}`},
		{"upstream error status", "assets-by-rid", http.StatusForbidden, `{"errorCode":"PERMISSION_DENIED","errorName":"Default:PermissionDenied","errorInstanceId":"00000000-0000-0000-0000-0000000000ab"}`,
			http.StatusForbidden, `{"error":"Nominal API request failed (errorInstanceId: 00000000-0000-0000-0000-0000000000ab)"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotPath, gotBody, gotCookie string
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				gotPath, gotBody, gotCookie = r.URL.Path, string(b), r.Header.Get("Cookie")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.upstreamStatus)
				w.Write([]byte(tc.upstreamBody))
			}))
			defer upstream.Close()
			ds := newTestDatasource(upstream.URL, &mockAuthService{}, &mockDatasourceService{})

			resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{
				Path: tc.path, Method: http.MethodPost, Body: []byte(`["` + assetRid + `"]`),
				Headers: map[string][]string{"Cookie": {"session=secret"}},
			})
			if resp.Status != tc.wantStatus || string(resp.Body) != tc.wantBody {
				t.Fatalf("reply = %d %s, want %d %s", resp.Status, resp.Body, tc.wantStatus, tc.wantBody)
			}
			if gotPath != "/scout/v1/asset/multiple" || gotBody != `["`+assetRid+`"]` || gotCookie != "" {
				t.Fatalf("upstream got %s %s (cookie %q), want the RIDs and no caller cookie", gotPath, gotBody, gotCookie)
			}
		})
	}
}

// A search Nominal answers with a server error keeps that status, including after the API client's
// retries. One that Nominal does not answer before the plugin's deadline gets 504.
func TestSearchAssetsUpstreamFailures(t *testing.T) {
	for _, tc := range []struct {
		name       string
		upstream   int // 0 holds the request until the caller gives up
		wantStatus int
	}{
		{"Nominal answers 503", http.StatusServiceUnavailable, http.StatusServiceUnavailable},
		{"Nominal answers 504", http.StatusGatewayTimeout, http.StatusGatewayTimeout},
		{"no answer before the deadline", 0, http.StatusGatewayTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.upstream == 0 {
					<-release
					return
				}
				w.WriteHeader(tc.upstream)
			}))
			defer upstream.Close()
			defer close(release)
			ds := newTestDatasource(upstream.URL, &mockAuthService{}, &mockDatasourceService{})
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			resp := callResourceWithContext(t, ctx, ds, &backend.CallResourceRequest{Path: "search-assets", Method: http.MethodPost, Body: []byte(`{"searchText":"x"}`)})
			if resp.Status != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", resp.Status, tc.wantStatus, resp.Body)
			}
		})
	}
}
