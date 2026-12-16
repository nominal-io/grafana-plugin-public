package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/grafana/grafana-plugin-sdk-go/backend"
	sdklog "github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/api/rids"
	authapi "github.com/nominal-io/nominal-api-go/authentication/api"
	datasourceapi "github.com/nominal-io/nominal-api-go/datasource/api"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	assetservice "github.com/nominal-io/nominal-api-go/scout/assets"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	datasourceservice "github.com/nominal-io/nominal-api-go/scout/datasource"
	tagapi "github.com/nominal-io/nominal-api-go/scout/tag/api"
	"github.com/nominal-io/nominal-api-go/timeseries/channelmetadata"
	channelmetadataapi "github.com/nominal-io/nominal-api-go/timeseries/channelmetadata/api"
	conjurehttpclient "github.com/palantir/conjure-go-runtime/v2/conjure-go-client/httpclient"
	conjureerrors "github.com/palantir/conjure-go-runtime/v2/conjure-go-contract/errors"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/safelong"
	"github.com/palantir/pkg/uuid"
)

type mockAuthService struct {
	authapi.AuthenticationServiceV2Client
	getMyProfileResponse authapi.UserV2
	getMyProfileError    error
}

func (m *mockAuthService) GetMyProfile(ctx context.Context, authHeader bearertoken.Token) (authapi.UserV2, error) {
	return m.getMyProfileResponse, m.getMyProfileError
}

func (m *mockAuthService) UpdateMyProfile(ctx context.Context, authHeader bearertoken.Token, req authapi.UpdateMyProfileRequest) (authapi.UserV2, error) {
	return authapi.UserV2{}, nil
}

func (m *mockAuthService) GetMySettings(ctx context.Context, authHeader bearertoken.Token) (authapi.UserSettings, error) {
	return authapi.UserSettings{}, nil
}

func (m *mockAuthService) UpdateMySettings(ctx context.Context, authHeader bearertoken.Token, settings authapi.UserSettings) (authapi.UserSettings, error) {
	return authapi.UserSettings{}, nil
}

func (m *mockAuthService) GetMyOrgSettings(ctx context.Context, authHeader bearertoken.Token) (authapi.OrgSettings, error) {
	return authapi.OrgSettings{}, nil
}

func (m *mockAuthService) UpdateMyOrgSettings(ctx context.Context, authHeader bearertoken.Token, settings authapi.OrgSettings) (authapi.OrgSettings, error) {
	return authapi.OrgSettings{}, nil
}

func (m *mockAuthService) SearchUsersV2(ctx context.Context, authHeader bearertoken.Token, req authapi.SearchUsersRequest) (authapi.SearchUsersResponseV2, error) {
	return authapi.SearchUsersResponseV2{}, nil
}

func (m *mockAuthService) GetUsers(ctx context.Context, authHeader bearertoken.Token, userRids []authapi.UserRid) ([]authapi.UserV2, error) {
	return nil, nil
}

func (m *mockAuthService) GetUser(ctx context.Context, authHeader bearertoken.Token, userRid authapi.UserRid) (authapi.UserV2, error) {
	return authapi.UserV2{}, nil
}

func (m *mockAuthService) IsMyCoachmarkDismissed(ctx context.Context, authHeader bearertoken.Token, coachmarkIdArg string) (bool, error) {
	return false, nil
}

func (m *mockAuthService) GetJwks(ctx context.Context) (authapi.Jwks, error) {
	return authapi.Jwks{}, nil
}

func (m *mockAuthService) GenerateMediaMtxToken(ctx context.Context, authHeader bearertoken.Token, requestArg authapi.GenerateMediaMtxTokenRequest) (authapi.GenerateMediaMtxTokenResponse, error) {
	return authapi.GenerateMediaMtxTokenResponse{}, nil
}

func (m *mockAuthService) ResetMyCoachmarkDismissal(ctx context.Context, authHeader bearertoken.Token, coachmarkIdArg string) error {
	return nil
}

type mockDatasourceService struct {
	datasourceservice.DataSourceServiceClient
	mu                     sync.Mutex // guards searchChannelsCalls and searchChannelsRequest
	searchChannelsResponse datasourceapi.SearchChannelsResponse
	searchChannelsError    error
	searchChannelsRequest  datasourceapi.SearchChannelsRequest
	searchChannelsCalls    int
	// searchChannelsFunc, when non-nil, overrides the static response and error,
	// so successive calls can differ (pagination).
	searchChannelsFunc func(ctx context.Context, authHeader bearertoken.Token, req datasourceapi.SearchChannelsRequest) (datasourceapi.SearchChannelsResponse, error)
}

func (m *mockDatasourceService) SearchChannels(ctx context.Context, authHeader bearertoken.Token, queryArg datasourceapi.SearchChannelsRequest) (datasourceapi.SearchChannelsResponse, error) {
	m.mu.Lock()
	m.searchChannelsCalls++
	m.searchChannelsRequest = queryArg
	m.mu.Unlock()
	if m.searchChannelsFunc != nil {
		return m.searchChannelsFunc(ctx, authHeader, queryArg)
	}
	return m.searchChannelsResponse, m.searchChannelsError
}

// mockChannelMetadata answers BatchGetChannelMetadata with the type of each requested channel it
// knows, keyed by "<data source RID>/<channel>", and leaves the others out as the API does.
type mockChannelMetadata struct {
	channelmetadata.ChannelMetadataServiceClient
	types map[string]api.SeriesDataType_Value
	err   error
	// wait, when set, runs before each call returns.
	wait func(ctx context.Context)

	mu       sync.Mutex
	requests [][]string // the channels each call asked for
}

func (m *mockChannelMetadata) BatchGetChannelMetadata(ctx context.Context, _ bearertoken.Token, req channelmetadataapi.BatchGetChannelMetadataRequest) (channelmetadataapi.BatchGetChannelMetadataResponse, error) {
	var asked []string
	var resp channelmetadataapi.BatchGetChannelMetadataResponse
	for _, r := range req.Requests {
		id := r.ChannelIdentifier
		key := id.DataSourceRid.String() + "/" + string(id.ChannelName)
		asked = append(asked, key)
		if t, ok := m.types[key]; ok {
			dataType := api.New_SeriesDataType(t)
			resp.Responses = append(resp.Responses, channelmetadataapi.ChannelMetadata{ChannelIdentifier: id, DataType: &dataType})
		}
	}
	m.mu.Lock()
	m.requests = append(m.requests, asked)
	m.mu.Unlock()
	if m.wait != nil {
		m.wait(ctx)
	}
	if err := ctx.Err(); err != nil {
		return channelmetadataapi.BatchGetChannelMetadataResponse{}, err
	}
	if m.err != nil {
		return channelmetadataapi.BatchGetChannelMetadataResponse{}, m.err
	}
	return resp, nil
}

// calls returns the channels each call asked for.
func (m *mockChannelMetadata) calls() [][]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.requests)
}

func (m *mockDatasourceService) searchChannelsCallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.searchChannelsCalls
}

func (m *mockDatasourceService) searchChannelsRequestSnapshot() datasourceapi.SearchChannelsRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.searchChannelsRequest
}

func (m *mockDatasourceService) SearchFilteredChannels(ctx context.Context, authHeader bearertoken.Token, queryArg datasourceapi.SearchFilteredChannelsRequest) (datasourceapi.SearchFilteredChannelsResponse, error) {
	return datasourceapi.SearchFilteredChannelsResponse{}, nil
}

func (m *mockDatasourceService) SearchHierarchicalChannels(ctx context.Context, authHeader bearertoken.Token, queryArg datasourceapi.SearchHierarchicalChannelsRequest) (datasourceapi.SearchHierarchicalChannelsResponse, error) {
	return datasourceapi.SearchHierarchicalChannelsResponse{}, nil
}

func (m *mockDatasourceService) IndexChannelPrefixTree(ctx context.Context, authHeader bearertoken.Token, requestArg datasourceapi.IndexChannelPrefixTreeRequest) (datasourceapi.ChannelPrefixTree, error) {
	return datasourceapi.ChannelPrefixTree{}, nil
}

func (m *mockDatasourceService) BatchGetChannelPrefixTrees(ctx context.Context, authHeader bearertoken.Token, requestArg datasourceapi.BatchGetChannelPrefixTreeRequest) (datasourceapi.BatchGetChannelPrefixTreeResponse, error) {
	return datasourceapi.BatchGetChannelPrefixTreeResponse{}, nil
}

func (m *mockDatasourceService) GetAvailableTagsForChannel(ctx context.Context, authHeader bearertoken.Token, requestArg datasourceapi.GetAvailableTagsForChannelRequest) (datasourceapi.GetAvailableTagsForChannelResponse, error) {
	return datasourceapi.GetAvailableTagsForChannelResponse{}, nil
}

func (m *mockDatasourceService) GetDataScopeBounds(ctx context.Context, authHeader bearertoken.Token, requestArg datasourceapi.BatchGetDataScopeBoundsRequest) (datasourceapi.BatchGetDataScopeBoundsResponse, error) {
	return datasourceapi.BatchGetDataScopeBoundsResponse{}, nil
}

func (m *mockDatasourceService) GetTagValuesForDataSource(ctx context.Context, authHeader bearertoken.Token, dataSourceRidArg rids.DataSourceRid, requestArg datasourceapi.GetTagValuesForDataSourceRequest) (map[api.TagName][]api.TagValue, error) {
	return nil, nil
}

func (m *mockDatasourceService) GetAvailableTagKeys(ctx context.Context, authHeader bearertoken.Token, dataSourceRidArg rids.DataSourceRid, requestArg datasourceapi.GetAvailableTagKeysRequest) (datasourceapi.GetAvailableTagKeysResponse, error) {
	return datasourceapi.GetAvailableTagKeysResponse{}, nil
}

func (m *mockDatasourceService) GetAvailableTagValues(ctx context.Context, authHeader bearertoken.Token, dataSourceRidArg rids.DataSourceRid, requestArg datasourceapi.GetAvailableTagValuesRequest) (datasourceapi.GetAvailableTagValuesResponse, error) {
	return datasourceapi.GetAvailableTagValuesResponse{}, nil
}

func (m *mockDatasourceService) BatchGetSeriesCount(ctx context.Context, authHeader bearertoken.Token, requestArg datasourceapi.BatchGetSeriesCountRequest) (datasourceapi.BatchGetSeriesCountResponse, error) {
	return datasourceapi.BatchGetSeriesCountResponse{}, nil
}

func (m *mockDatasourceService) GetMatchingChannelsWithTags(ctx context.Context, authHeader bearertoken.Token, requestArg datasourceapi.GetMatchingChannelsWithTagsRequest) (datasourceapi.GetMatchingChannelsWithTagsResponse, error) {
	return datasourceapi.GetMatchingChannelsWithTagsResponse{}, nil
}

var _ authapi.AuthenticationServiceV2Client = (*mockAuthService)(nil)
var _ datasourceservice.DataSourceServiceClient = (*mockDatasourceService)(nil)

// fakeTagSearchService answers each batch request from keys or values and records the requests.
// Request ids are the sources' positions in the route's request, as strings.
type fakeTagSearchService struct {
	tagapi.TagSearchServiceClient
	keys        func(tagapi.BatchGetAvailableTagKeysRequest) (tagapi.BatchGetAvailableTagKeysResponse, error)
	values      func(tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error)
	keyRequests []tagapi.BatchGetAvailableTagKeysRequest
	valRequests []tagapi.BatchGetAvailableTagValuesRequest
	mu          sync.Mutex
}

func (f *fakeTagSearchService) BatchGetAvailableTagKeys(_ context.Context, _ bearertoken.Token, req tagapi.BatchGetAvailableTagKeysRequest) (tagapi.BatchGetAvailableTagKeysResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.keyRequests = append(f.keyRequests, req)
	return f.keys(req)
}

func (f *fakeTagSearchService) BatchGetAvailableTagValues(_ context.Context, _ bearertoken.Token, req tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.valRequests = append(f.valRequests, req)
	return f.values(req)
}

func callResourceAndCapture(t *testing.T, ds *Datasource, req *backend.CallResourceRequest) *backend.CallResourceResponse {
	t.Helper()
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
	return captured
}

func newTestAssetServer(t *testing.T, assets map[string]assetItem, searchResults []assetSearchPage) *httptest.Server {
	t.Helper()
	server, _ := newCountingAssetServer(t, assets, searchResults)
	return server
}

// newCountingAssetServer is newTestAssetServer plus a count of batch asset
// lookups, for tests that assert how often the backend was actually reached.
// Every search gets the first of searchResults.
func newCountingAssetServer(t *testing.T, assets map[string]assetItem, searchResults []assetSearchPage) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var assetFetches atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/scout/v1/asset/multiple":
			assetFetches.Add(1)
			var rids []string
			body, _ := io.ReadAll(r.Body)
			if err := json.Unmarshal(body, &rids); err != nil {
				http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
				return
			}
			result := make(map[string]any)
			for _, rid := range rids {
				if asset, ok := assets[rid]; ok {
					result[rid] = assetJSON(asset)
				}
			}
			json.NewEncoder(w).Encode(result)

		case "/scout/v1/search-assets":
			var page assetSearchPage
			if len(searchResults) > 0 {
				page = searchResults[0]
			}
			json.NewEncoder(w).Encode(page)

		default:
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		}
	}))
	return server, &assetFetches
}

// assetSearchPage is one page from the fake search-assets endpoint.
type assetSearchPage struct {
	Results       []assetItem
	NextPageToken string
}

func (p assetSearchPage) MarshalJSON() ([]byte, error) {
	results := make([]any, len(p.Results))
	for i, asset := range p.Results {
		results[i] = assetJSON(asset)
	}
	body := map[string]any{"results": results}
	if p.NextPageToken != "" {
		body["nextPageToken"] = p.NextPageToken
	}
	return json.Marshal(body)
}

// assetJSON encodes an asset the way the asset API does. A fixture data source without a RID gets a
// placeholder one, because the API always sends it.
func assetJSON(asset assetItem) map[string]any {
	scopes := make([]any, len(asset.DataScopes))
	for i, scope := range asset.DataScopes {
		source := scope.DataSource
		sourceRid, ok := dataSourceRidFor(source)
		if !ok {
			sourceRid = "ri.test.main." + strings.ToLower(source.Type) + ".placeholder"
		}
		scopes[i] = map[string]any{
			"dataScopeName": scope.DataScopeName,
			"dataSource":    map[string]any{"type": source.Type, source.Type: sourceRid},
		}
	}
	return map[string]any{"rid": asset.Rid, "title": asset.Title, "labels": asset.Labels, "dataScopes": scopes}
}

// newTestAssetService returns an asset API client for a fake server.
func newTestAssetService(baseURL string, params ...conjurehttpclient.ClientParam) assetservice.AssetServiceClient {
	client, err := newConjureClient(baseURL, params...)
	if err != nil {
		panic(err)
	}
	return assetservice.NewAssetServiceClient(client)
}

// upstreamError is the error a Conjure client returns when the Nominal API answers with status.
func upstreamError(status int) error {
	switch status {
	case http.StatusBadRequest:
		return conjureerrors.NewInvalidArgument()
	case http.StatusUnauthorized:
		return conjureerrors.NewUnauthorized()
	case http.StatusForbidden:
		return conjureerrors.NewPermissionDenied()
	case http.StatusNotFound:
		return conjureerrors.NewNotFound()
	}
	return conjureerrors.NewInternal()
}

func newTestDatasource(baseURL string, authSvc authapi.AuthenticationServiceV2Client, dsSvc datasourceservice.DataSourceServiceClient) *Datasource {
	return withCatalog(&Datasource{
		settings: backend.DataSourceInstanceSettings{
			JSONData:                []byte(fmt.Sprintf(`{"baseUrl": "%s"}`, baseURL)),
			DecryptedSecureJSONData: map[string]string{"apiKey": "test-api-key"},
		},
		authService:         authSvc,
		assetService:        newTestAssetService(baseURL),
		datasourceService:   dsSvc,
		resourceHTTPClient:  &http.Client{},
		defaultSQLWorkspace: newTTLCache[string](catalogCacheTTL),
	})
}

// withCatalog wires a test Datasource to a catalog the way NewDatasource does.
func withCatalog(ds *Datasource) *Datasource {
	if ds.datasourceService == nil {
		ds.datasourceService = &mockDatasourceService{}
	}
	ds.nominalCatalog = newNominalCatalog(ds.assetService, ds.datasourceService, ds.channelMetadata)
	ds.templateVariableCatalog = newTemplateVariableCatalog(ds.nominalCatalog)
	return ds
}

func newTestQueryExecution(ds *Datasource, config *models.PluginSettings) *NominalQueryExecution {
	if config == nil {
		config = &models.PluginSettings{
			Secrets: &models.SecretPluginSettings{AuthToken: "test-key"},
		}
	}
	return newNominalQueryExecution(ds, config)
}

func mustMarshal(v interface{}) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}

type mockComputeService struct {
	computeapi1.ComputeServiceClient
	mu                    sync.Mutex
	batchComputeCalls     int
	lastBatchRequest      computeapi1.BatchComputeWithUnitsRequest
	batchRequests         []computeapi1.BatchComputeWithUnitsRequest
	batchComputeResponse  computeapi.BatchComputeWithUnitsResponse
	batchComputeResponses []computeapi.BatchComputeWithUnitsResponse
	batchComputeError     error
	batchComputeErrors    []error
	singleComputeCalls    int
	// batchComputeFunc, if set, replaces the static responses. Use it when call
	// order is nondeterministic (parallel batches).
	batchComputeFunc func(requestArg computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error)

	killCalls []killCall
}

// killCall records what one BatchKillRequests carried, including the identity
// on its context.
type killCall struct {
	ids []uuid.UUID
	ua  userAgentComponents
}

func (m *mockComputeService) Compute(ctx context.Context, authHeader bearertoken.Token, requestArg computeapi1.ComputeNodeRequest) (computeapi.ComputeNodeResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.singleComputeCalls++
	return computeapi.ComputeNodeResponse{}, nil
}

func (m *mockComputeService) ParameterizedCompute(ctx context.Context, authHeader bearertoken.Token, requestArg computeapi1.ParameterizedComputeNodeRequest) (computeapi.ParameterizedComputeNodeResponse, error) {
	return computeapi.ParameterizedComputeNodeResponse{}, nil
}

func (m *mockComputeService) ComputeUnits(ctx context.Context, authHeader bearertoken.Token, requestArg computeapi1.ComputeUnitsRequest) (computeapi.ComputeUnitResult, error) {
	return computeapi.ComputeUnitResult{}, nil
}

func (m *mockComputeService) BatchComputeWithUnits(ctx context.Context, authHeader bearertoken.Token, requestArg computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
	m.mu.Lock()
	m.batchComputeCalls++
	m.lastBatchRequest = requestArg
	m.batchRequests = append(m.batchRequests, requestArg)
	callback := m.batchComputeFunc
	callIndex := m.batchComputeCalls - 1
	var indexedErr error
	if callIndex < len(m.batchComputeErrors) {
		indexedErr = m.batchComputeErrors[callIndex]
	}
	var indexedResp *computeapi.BatchComputeWithUnitsResponse
	if callIndex < len(m.batchComputeResponses) {
		indexedResp = &m.batchComputeResponses[callIndex]
	}
	fallbackErr := m.batchComputeError
	fallbackResp := m.batchComputeResponse
	m.mu.Unlock()

	// A blocking callback must not hold the mock mutex: BatchKillRequests and
	// the snapshot helpers take it, so a callback that waits on a kill landing
	// would deadlock.
	if callback != nil {
		return callback(requestArg)
	}

	if indexedErr != nil {
		return computeapi.BatchComputeWithUnitsResponse{}, indexedErr
	}
	if indexedResp != nil {
		return *indexedResp, nil
	}
	if fallbackErr != nil {
		return computeapi.BatchComputeWithUnitsResponse{}, fallbackErr
	}
	return fallbackResp, nil
}

func (m *mockComputeService) BatchComputeUnits(ctx context.Context, authHeader bearertoken.Token, requestArg computeapi1.BatchComputeUnitsRequest) (computeapi.BatchComputeUnitResult, error) {
	return computeapi.BatchComputeUnitResult{}, nil
}

func (m *mockComputeService) ComputeWithUnits(ctx context.Context, authHeader bearertoken.Token, requestArg computeapi1.ComputeWithUnitsRequest) (computeapi.ComputeWithUnitsResponse, error) {
	return computeapi.ComputeWithUnitsResponse{}, nil
}

func (m *mockComputeService) BatchKillRequests(ctx context.Context, authHeader bearertoken.Token, requestArg computeapi.BatchKillRequestsRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ua, _ := userAgentComponentsFromContext(ctx)
	m.killCalls = append(m.killCalls, killCall{
		ids: append([]uuid.UUID(nil), requestArg.RequestIds...),
		ua:  ua,
	})
	return nil
}

func (m *mockComputeService) killCallsSnapshot() []killCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]killCall(nil), m.killCalls...)
}

// createMockEnumComputeResult returns an Arrow bucketed enum response with one
// bucket per value, 60 s apart, each holding only that value.
func createMockEnumComputeResult(values ...string) computeapi.ComputeWithUnitsResult {
	var rows []enumRow
	for i, v := range values {
		rows = append(rows, enumRow{ts: 1704067200_000000000 + int64(i)*60_000000000, hist: []enumCount{{v, 1}}})
	}
	plot := computeapi.ArrowPlot{ArrowBinary: createTestArrowBucketedEnum(rows)}
	return computeapi.ComputeWithUnitsResult{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(
		computeapi.NewComputeNodeResponseFromArrowBucketedEnum(plot))}
}

type enumCount struct {
	key string
	n   uint64
}

// enumRow is one bucket: its end time, its histogram in wire order, and its
// last value, which defaults to the last histogram key.
type enumRow struct {
	ts    int64
	hist  []enumCount
	last  string
	first int64  // first sample's timestamp; zero means ts
	tags  string // a JSON object; when the first row has one, the table gets tags and group_size
}

// runLengths returns, for each tag, the length of the run of equal tags that contains it.
func runLengths(tags []string) []int64 {
	out := make([]int64, len(tags))
	for i := 0; i < len(tags); {
		j := i
		for j < len(tags) && tags[j] == tags[i] {
			j++
		}
		for k := i; k < j; k++ {
			out[k] = int64(j - i)
		}
		i = j
	}
	return out
}

// extractArrowBucketedNumericSeries decodes a numeric table into one series per spec.
func extractArrowBucketedNumericSeries(plot computeapi.ArrowPlot, specs []aggColumnSpec) ([]AggregationSeries, error) {
	result, _, err := decodeArrowBucketedNumeric(plot, specs, 0)
	if err != nil {
		return nil, err
	}
	return result[0].AggSeries, nil
}

// createTestArrowBucketedEnum writes one zstd record batch per argument.
// No batches gives a schema-only stream, as an empty range returns.
func createTestArrowBucketedEnum(batches ...[]enumRow) []byte {
	fields := []arrow.Field{
		{Name: "end_bucket_timestamp", Type: arrow.PrimitiveTypes.Int64},
		{Name: "histogram", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Uint64)},
		{Name: "last_value", Type: arrow.BinaryTypes.String},
		{Name: "first_timestamp", Type: arrow.PrimitiveTypes.Int64},
	}
	grouped := len(batches) > 0 && len(batches[0]) > 0 && batches[0][0].tags != ""
	if grouped {
		fields = append(fields,
			arrow.Field{Name: "tags", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}},
			arrow.Field{Name: "group_size", Type: arrow.PrimitiveTypes.Int64})
	}
	var tags []string
	for _, rows := range batches {
		for _, row := range rows {
			tags = append(tags, row.tags)
		}
	}
	sizes := runLengths(tags)
	schema := arrow.NewSchema(fields, nil)
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithZstd())
	next := 0 // index of the next row to write across all batches
	for _, rows := range batches {
		rb := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		ts, hist, last, first := rb.Field(0).(*array.Int64Builder), rb.Field(1).(*array.MapBuilder), rb.Field(2).(*array.StringBuilder), rb.Field(3).(*array.Int64Builder)
		keys, counts := hist.KeyBuilder().(*array.StringBuilder), hist.ItemBuilder().(*array.Uint64Builder)
		for _, row := range rows {
			ts.Append(row.ts)
			hist.Append(true)
			for _, c := range row.hist {
				keys.Append(c.key)
				counts.Append(c.n)
			}
			if row.last == "" && len(row.hist) > 0 {
				row.last = row.hist[len(row.hist)-1].key
			}
			last.Append(row.last)
			if row.first == 0 {
				row.first = row.ts
			}
			first.Append(row.first)
			if grouped {
				if err := rb.Field(4).(*array.BinaryDictionaryBuilder).AppendString(row.tags); err != nil {
					panic(err)
				}
				rb.Field(5).(*array.Int64Builder).Append(sizes[next])
				next++
			}
		}
		rec := rb.NewRecordBatch()
		if err := w.Write(rec); err != nil {
			panic(err)
		}
		rec.Release()
		rb.Release()
	}
	if err := w.Close(); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// Column order is reversed from production (timestamp first) on purpose, to
// exercise name-based column lookup.
func createTestArrowBucketedNumeric(timestamps []int64, means []float64, nullMask []bool) []byte {
	return createTestArrowTwoColumn("end_bucket_timestamp", "mean", timestamps, means, nullMask)
}

// Raw-point schema returned for LTTB: timestamp and value, no end_bucket_timestamp.
func createTestArrowRawNumeric(timestamps []int64, values []float64) []byte {
	return createTestArrowTwoColumn("timestamp", "value", timestamps, values, nil)
}

func createTestArrowTwoColumn(tsName, valueName string, timestamps []int64, means []float64, nullMask []bool) []byte {
	pool := memory.DefaultAllocator
	schema := arrow.NewSchema([]arrow.Field{
		{Name: tsName, Type: arrow.PrimitiveTypes.Int64},
		{Name: valueName, Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)

	tsBuilder := array.NewInt64Builder(pool)
	meanBuilder := array.NewFloat64Builder(pool)
	defer tsBuilder.Release()
	defer meanBuilder.Release()

	for i, ts := range timestamps {
		tsBuilder.Append(ts)
		if nullMask != nil && nullMask[i] {
			meanBuilder.AppendNull()
		} else {
			meanBuilder.Append(means[i])
		}
	}

	tsArr := tsBuilder.NewArray()
	meanArr := meanBuilder.NewArray()
	defer tsArr.Release()
	defer meanArr.Release()

	rec := array.NewRecord(schema, []arrow.Array{tsArr, meanArr}, int64(len(timestamps)))
	defer rec.Release()

	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := writer.Write(rec); err != nil {
		panic(err)
	}
	writer.Close()
	return buf.Bytes()
}

type nullableInt64Values struct {
	values []int64
	nulls  []bool
}

func buildFirstLastArrow(
	tb testing.TB,
	endBucketTs []int64,
	firstValues []float64,
	firstTimestamps nullableInt64Values,
	lastValues []float64,
	lastTimestamps nullableInt64Values,
) []byte {
	tb.Helper()
	rows := len(endBucketTs)
	if len(firstValues) != rows {
		tb.Fatalf("len(firstValues) = %d, want %d", len(firstValues), rows)
	}
	if len(firstTimestamps.values) != rows {
		tb.Fatalf("len(firstTimestamps.values) = %d, want %d", len(firstTimestamps.values), rows)
	}
	if firstTimestamps.nulls != nil && len(firstTimestamps.nulls) != rows {
		tb.Fatalf("len(firstTimestamps.nulls) = %d, want %d", len(firstTimestamps.nulls), rows)
	}
	if len(lastValues) != rows {
		tb.Fatalf("len(lastValues) = %d, want %d", len(lastValues), rows)
	}
	if len(lastTimestamps.values) != rows {
		tb.Fatalf("len(lastTimestamps.values) = %d, want %d", len(lastTimestamps.values), rows)
	}
	if lastTimestamps.nulls != nil && len(lastTimestamps.nulls) != rows {
		tb.Fatalf("len(lastTimestamps.nulls) = %d, want %d", len(lastTimestamps.nulls), rows)
	}

	pool := memory.DefaultAllocator
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "end_bucket_timestamp", Type: arrow.PrimitiveTypes.Int64},
		{Name: "first_value", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "first_timestamp", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "last_value", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "last_timestamp", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	tsBuilder := array.NewInt64Builder(pool)
	firstValueBuilder := array.NewFloat64Builder(pool)
	firstTimestampBuilder := array.NewInt64Builder(pool)
	lastValueBuilder := array.NewFloat64Builder(pool)
	lastTimestampBuilder := array.NewInt64Builder(pool)
	for row := 0; row < rows; row++ {
		tsBuilder.Append(endBucketTs[row])
		firstValueBuilder.Append(firstValues[row])
		if firstTimestamps.nulls != nil && firstTimestamps.nulls[row] {
			firstTimestampBuilder.AppendNull()
		} else {
			firstTimestampBuilder.Append(firstTimestamps.values[row])
		}
		lastValueBuilder.Append(lastValues[row])
		if lastTimestamps.nulls != nil && lastTimestamps.nulls[row] {
			lastTimestampBuilder.AppendNull()
		} else {
			lastTimestampBuilder.Append(lastTimestamps.values[row])
		}
	}

	tsArr := tsBuilder.NewArray()
	firstValueArr := firstValueBuilder.NewArray()
	firstTimestampArr := firstTimestampBuilder.NewArray()
	lastValueArr := lastValueBuilder.NewArray()
	lastTimestampArr := lastTimestampBuilder.NewArray()
	tsBuilder.Release()
	firstValueBuilder.Release()
	firstTimestampBuilder.Release()
	lastValueBuilder.Release()
	lastTimestampBuilder.Release()

	rec := array.NewRecord(schema, []arrow.Array{
		tsArr,
		firstValueArr,
		firstTimestampArr,
		lastValueArr,
		lastTimestampArr,
	}, int64(rows))
	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := writer.Write(rec); err != nil {
		tb.Fatalf("write FIRST/LAST Arrow record: %v", err)
	}
	if err := writer.Close(); err != nil {
		tb.Fatalf("close FIRST/LAST Arrow writer: %v", err)
	}

	rec.Release()
	tsArr.Release()
	firstValueArr.Release()
	firstTimestampArr.Release()
	lastValueArr.Release()
	lastTimestampArr.Release()

	return buf.Bytes()
}

type testArrowMultiAggNullPattern func(row int, column int) bool

// Arrow buffer with end_bucket_timestamp plus named float64 columns ("mean", "min", ...).
func createTestArrowMultiAgg(timestamps []int64, columns map[string][]float64) []byte {
	return createTestArrowMultiAggWithNullPattern(nil, timestamps, columns, nil)
}

func createTestArrowMultiAggWithNullPattern(
	tb testing.TB,
	timestamps []int64,
	columns map[string][]float64,
	nullPattern testArrowMultiAggNullPattern,
) []byte {
	return createTestArrowMultiAggGrouped(tb, timestamps, columns, nullPattern, nil)
}

// testGrouping adds the tags and group_size columns of a grouped response. tags is one JSON
// object per row, and group_size is each row's run length. batchRows splits the table into record
// batches of those row counts; nil writes one batch.
type testGrouping struct {
	tags       []string
	dictionary bool
	batchRows  []int64
}

// groupingColumns returns the tags and group_size fields and arrays for a table of len(tags) rows.
func (g testGrouping) groupingColumns(pool memory.Allocator) ([]arrow.Field, []arrow.Array) {
	var tagsType arrow.DataType = arrow.BinaryTypes.String
	var tagsBuilder array.Builder = array.NewStringBuilder(pool)
	if g.dictionary {
		tagsType = &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
		tagsBuilder = array.NewBuilder(pool, tagsType)
	}
	defer tagsBuilder.Release()
	sizes := array.NewInt64Builder(pool)
	defer sizes.Release()
	runs := runLengths(g.tags)
	for row, tag := range g.tags {
		if err := tagsBuilder.(interface{ AppendValueFromString(string) error }).AppendValueFromString(tag); err != nil {
			panic(err)
		}
		sizes.Append(runs[row])
	}
	return []arrow.Field{{Name: "tags", Type: tagsType}, {Name: "group_size", Type: arrow.PrimitiveTypes.Int64}},
		[]arrow.Array{tagsBuilder.NewArray(), sizes.NewArray()}
}

// writeBatches writes rec as one IPC stream, split into batches of g.batchRows rows.
func (g *testGrouping) writeBatches(w *ipc.Writer, rec arrow.RecordBatch) error {
	if g == nil || g.batchRows == nil {
		return w.Write(rec)
	}
	var start int64
	for _, n := range g.batchRows {
		part := rec.NewSlice(start, start+n)
		err := w.Write(part)
		part.Release()
		if err != nil {
			return err
		}
		start += n
	}
	return nil
}

func createTestArrowMultiAggGrouped(
	tb testing.TB,
	timestamps []int64,
	columns map[string][]float64,
	nullPattern testArrowMultiAggNullPattern,
	grouping *testGrouping,
) []byte {
	if tb != nil {
		tb.Helper()
	}
	failf := func(format string, args ...any) {
		if tb != nil {
			tb.Fatalf(format, args...)
		}
		panic(fmt.Sprintf(format, args...))
	}

	pool := memory.DefaultAllocator
	fields := []arrow.Field{
		{Name: "end_bucket_timestamp", Type: arrow.PrimitiveTypes.Int64},
	}
	// Deterministic column order across all standard aggregations.
	colOrder := []string{"mean", "min", "max", "count", "variance", "global_min", "global_max"}
	var orderedNames []string
	for _, name := range colOrder {
		if _, ok := columns[name]; ok {
			orderedNames = append(orderedNames, name)
		}
	}
	if len(orderedNames) != len(columns) {
		failf("unsupported multi-aggregation fixture columns; supported columns are %v", colOrder)
	}
	for _, name := range orderedNames {
		fields = append(fields, arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Float64, Nullable: true})
	}
	var groupArrays []arrow.Array
	if grouping != nil {
		var groupFields []arrow.Field
		groupFields, groupArrays = grouping.groupingColumns(pool)
		fields = append(fields, groupFields...)
		for _, a := range groupArrays {
			defer a.Release()
		}
	}
	schema := arrow.NewSchema(fields, nil)

	tsBuilder := array.NewInt64Builder(pool)
	defer tsBuilder.Release()
	for _, ts := range timestamps {
		tsBuilder.Append(ts)
	}
	tsArr := tsBuilder.NewArray()
	defer tsArr.Release()

	arrays := []arrow.Array{tsArr}
	for column, name := range orderedNames {
		if len(columns[name]) != len(timestamps) {
			failf("column %q has %d values, want %d", name, len(columns[name]), len(timestamps))
		}
		b := array.NewFloat64Builder(pool)
		for row, v := range columns[name] {
			if nullPattern != nil && nullPattern(row, column) {
				b.AppendNull()
				continue
			}
			b.Append(v)
		}
		arr := b.NewArray()
		defer arr.Release()
		arrays = append(arrays, arr)
		b.Release()
	}

	rec := array.NewRecordBatch(schema, append(arrays, groupArrays...), int64(len(timestamps)))
	defer rec.Release()

	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := grouping.writeBatches(writer, rec); err != nil {
		failf("write multi-aggregation Arrow record: %v", err)
	}
	if err := writer.Close(); err != nil {
		failf("close multi-aggregation Arrow writer: %v", err)
	}
	return buf.Bytes()
}

// testTimestamp builds an api.Timestamp at whole-second precision.
func testTimestamp(seconds int64) api.Timestamp {
	return api.Timestamp{
		Seconds: safelong.SafeLong(seconds),
		Nanos:   safelong.SafeLong(0),
	}
}

// A nil timestamps slice yields one ascending minute-spaced timestamp per message.
func createMockPagedLogResult(messages []string, args []map[string]string, timestamps []api.Timestamp) computeapi.ComputeWithUnitsResult {
	baseTime := int64(1704067200) // 2024-01-01 00:00:00 UTC
	if timestamps == nil {
		timestamps = make([]api.Timestamp, len(messages))
		for i := range messages {
			timestamps[i] = testTimestamp(baseTime + int64(i*60))
		}
	}
	values := make([]computeapi.LogValue, len(messages))
	for i, msg := range messages {
		values[i] = computeapi.LogValue{
			Message: msg,
			Id:      [16]byte{byte(i)},
		}
		if args != nil && i < len(args) {
			values[i].Args = args[i]
		}
	}
	pagedLog := computeapi.PagedLogPlot{
		Timestamps: timestamps,
		Values:     values,
	}
	computeResponse := computeapi.NewComputeNodeResponseFromPagedLog(pagedLog)
	computeResult := computeapi.NewComputeNodeResultFromSuccess(computeResponse)
	return computeapi.ComputeWithUnitsResult{
		ComputeResult: computeResult,
	}
}

func newQueryRequestForURL(baseURL string, queries []backend.DataQuery) *backend.QueryDataRequest {
	return &backend.QueryDataRequest{
		PluginContext: backend.PluginContext{
			DataSourceInstanceSettings: &backend.DataSourceInstanceSettings{
				JSONData:                []byte(fmt.Sprintf(`{"baseUrl":%q}`, baseURL)),
				DecryptedSecureJSONData: map[string]string{"apiKey": "test-key"},
			},
		},
		Queries: queries,
	}
}

const testBaseURL = "https://api.test.com"

func testDatasourceSettings() backend.DataSourceInstanceSettings {
	return backend.DataSourceInstanceSettings{JSONData: []byte(fmt.Sprintf(`{"baseUrl":%q}`, testBaseURL))}
}

func newQueryRequest(queries []backend.DataQuery) *backend.QueryDataRequest {
	return newQueryRequestForURL(testBaseURL, queries)
}

func createMockErrorResult(code int, errorType string) computeapi.ComputeWithUnitsResult {
	errorResult := computeapi.ErrorResult{
		Code:      computeapi.ErrorCode(code),
		ErrorType: computeapi.ErrorType(errorType),
	}

	computeResult := computeapi.NewComputeNodeResultFromError(errorResult)

	return computeapi.ComputeWithUnitsResult{
		ComputeResult: computeResult,
	}
}

// Mirrors production: numeric queries send OutputFormat=ARROW_V4 and receive
// an ArrowBucketedNumericPlot with a mean column.
func createMockArrowComputeResult(values []float64) computeapi.ComputeWithUnitsResult {
	baseTime := int64(1704067200000000000) // 2024-01-01 00:00:00 UTC in nanos
	timestamps := make([]int64, len(values))
	for i := range timestamps {
		timestamps[i] = baseTime + int64(i*60)*1_000_000_000
	}
	arrowBytes := createTestArrowBucketedNumeric(timestamps, values, nil)
	arrowPlot := computeapi.ArrowPlot{ArrowBinary: arrowBytes}
	computeResponse := computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(arrowPlot)
	computeResult := computeapi.NewComputeNodeResultFromSuccess(computeResponse)
	return computeapi.ComputeWithUnitsResult{
		ComputeResult: computeResult,
	}
}

func createMockEnumPointComputeResult(value string) computeapi.ComputeWithUnitsResult {
	enumPoint := computeapi.EnumPoint{
		Timestamp: api.Timestamp{
			Seconds: safelong.SafeLong(1704067200),
			Nanos:   safelong.SafeLong(0),
		},
		Value: value,
	}

	computeResponse := computeapi.NewComputeNodeResponseFromEnumPoint(&enumPoint)
	computeResult := computeapi.NewComputeNodeResultFromSuccess(computeResponse)

	return computeapi.ComputeWithUnitsResult{
		ComputeResult: computeResult,
	}
}

// Arrow buffer in the FIRST_POINT/LAST_POINT schema: end_bucket_timestamp,
// first_value, first_timestamp, last_value, last_timestamp.
func createTestArrowFirstLast(
	tb testing.TB,
	endBucketTs []int64,
	firstValues []float64, firstTimestamps []int64,
	lastValues []float64, lastTimestamps []int64,
) []byte {
	tb.Helper()
	return buildFirstLastArrow(tb, endBucketTs, firstValues, nullableInt64Values{
		values: firstTimestamps,
	}, lastValues, nullableInt64Values{
		values: lastTimestamps,
	})
}

func createMockLogPointResult(message string, args map[string]string) computeapi.ComputeWithUnitsResult {
	logPoint := computeapi.LogPoint{
		Timestamp: api.Timestamp{
			Seconds: safelong.SafeLong(1704067200),
			Nanos:   safelong.SafeLong(0),
		},
		Value: computeapi.LogValue{
			Message: message,
			Id:      [16]byte{0x01},
			Args:    args,
		},
	}
	computeResponse := computeapi.NewComputeNodeResponseFromLogPoint(&logPoint)
	computeResult := computeapi.NewComputeNodeResultFromSuccess(computeResponse)
	return computeapi.ComputeWithUnitsResult{
		ComputeResult: computeResult,
	}
}

// errorCountingLogger counts Error calls and discards everything else.
type errorCountingLogger struct {
	sdklog.Logger
	errors atomic.Int32
}

func (l *errorCountingLogger) Error(string, ...any) { l.errors.Add(1) }

// FromContext keeps counting: the SDK request logger logs through the context logger.
func (l *errorCountingLogger) FromContext(context.Context) sdklog.Logger { return l }

func newErrorCountingLogger() *errorCountingLogger {
	return &errorCountingLogger{Logger: sdklog.NewNullLogger()}
}

// countErrorLogs installs an errorCountingLogger as the default logger for the test.
func countErrorLogs(t *testing.T) *errorCountingLogger {
	t.Helper()
	logger := newErrorCountingLogger()
	previous := sdklog.DefaultLogger
	sdklog.DefaultLogger = logger
	t.Cleanup(func() { sdklog.DefaultLogger = previous })
	return logger
}

// prepareOne prepares a single query the way Execute does.
func prepareOne(e *NominalQueryExecution, q backend.DataQuery) (preparedQuery, *backend.DataResponse) {
	prepared, failed := e.prepareQueries(context.Background(), []backend.DataQuery{q})
	if response, ok := failed[q.RefID]; ok {
		return preparedQuery{}, &response
	}
	return prepared[0], nil
}
