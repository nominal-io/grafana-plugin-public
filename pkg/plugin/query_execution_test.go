package plugin

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/useragent"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	runv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/run/v1"
	"github.com/palantir/pkg/uuid"
)

func TestPartitionPreparedQueriesKeepsQueryModelPairs(t *testing.T) {
	prepared := []preparedQuery{
		{
			Query: backend.DataQuery{RefID: "numeric"},
			Model: NominalQueryModel{Channel: "temperature", ChannelDataType: "numeric"},
			Kind:  preparedQueryBatchable,
		},
		{
			Query: backend.DataQuery{RefID: "logs"},
			Model: NominalQueryModel{Channel: "app.logs", ChannelDataType: "log"},
			Kind:  preparedQueryBatchable,
		},
		{
			Query: backend.DataQuery{RefID: "string"},
			Model: NominalQueryModel{Channel: "state", ChannelDataType: "string"},
			Kind:  preparedQueryBatchable,
		},
		{
			Query: backend.DataQuery{RefID: "joints"},
			Model: NominalQueryModel{Channel: "joints", ChannelDataType: ChannelDataTypeDoubleArray, ArrayAllElements: true},
			Kind:  preparedQueryBatchable,
		},
	}

	logBatch, wholeArrays, otherBatch := partitionPreparedQueries(prepared)
	if len(wholeArrays) != 1 || wholeArrays[0].Query.RefID != "joints" {
		t.Fatalf("whole arrays = %+v, want the joints query alone", wholeArrays)
	}

	if len(logBatch.queries) != 1 || len(logBatch.models) != 1 {
		t.Fatalf("expected one log query/model pair, got %d queries and %d models", len(logBatch.queries), len(logBatch.models))
	}
	if logBatch.queries[0].RefID != "logs" || logBatch.models[0].Channel != "app.logs" {
		t.Fatalf("log pair was not preserved: query=%v model=%v", logBatch.queries[0].RefID, logBatch.models[0].Channel)
	}

	if len(otherBatch.queries) != 2 || len(otherBatch.models) != 2 {
		t.Fatalf("expected two non-log query/model pairs, got %d queries and %d models", len(otherBatch.queries), len(otherBatch.models))
	}
	for i := range otherBatch.queries {
		if otherBatch.queries[i].RefID == "numeric" && otherBatch.models[i].Channel != "temperature" {
			t.Fatalf("numeric query/model pair was not preserved: model=%v", otherBatch.models[i].Channel)
		}
		if otherBatch.queries[i].RefID == "string" && otherBatch.models[i].Channel != "state" {
			t.Fatalf("string query/model pair was not preserved: model=%v", otherBatch.models[i].Channel)
		}
	}
}

func makeBatchableQueries(count int, timeRange backend.TimeRange) []backend.DataQuery {
	queries := make([]backend.DataQuery, count)
	for i := 0; i < count; i++ {
		queries[i] = backend.DataQuery{
			RefID:     fmt.Sprintf("Q%03d", i),
			JSON:      mustMarshal(NominalQueryModel{AssetRid: fmt.Sprintf("ri.nominal.main.asset.%d", i+1), Channel: fmt.Sprintf("temp%d", i+1), DataScopeName: "ds1"}),
			TimeRange: timeRange,
		}
	}
	return queries
}

func makeBatchComputeWithUnitsResponse(count int) computeapi.BatchComputeWithUnitsResponse {
	results := make([]computeapi.ComputeWithUnitsResult, count)
	for i := 0; i < count; i++ {
		results[i] = createMockArrowComputeResult([]float64{float64(i + 1)})
	}
	return computeapi.BatchComputeWithUnitsResponse{Results: results}
}

func TestBatchQueryExecution(t *testing.T) {
	mockService := &mockComputeService{}

	mockService.batchComputeResponse = computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{
			createMockArrowComputeResult([]float64{1.0, 2.0, 3.0}),
			createMockArrowComputeResult([]float64{4.0, 5.0, 6.0}),
			createMockArrowComputeResult([]float64{7.0, 8.0, 9.0}),
		},
	}

	ds := withCatalog(&Datasource{
		settings:       testDatasourceSettings(),
		computeService: mockService,
	})

	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}

	queries := []backend.DataQuery{
		{
			RefID:     "A",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp1", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "B",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.2", Channel: "temp2", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "C",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.3", Channel: "temp3", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
	}

	req := newQueryRequest(queries)

	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// All queries leave ChannelDataType unset, so they land in one non-log
	// partition and one batch call. Adding a log query here makes it two.
	// See TestMixedLogNumericParallelBatch for the partitioned case.
	if mockService.batchComputeCalls != 1 {
		t.Errorf("expected 1 batch compute call, got %d", mockService.batchComputeCalls)
	}

	if mockService.singleComputeCalls != 0 {
		t.Errorf("expected 0 single compute calls, got %d", mockService.singleComputeCalls)
	}

	if len(mockService.lastBatchRequest.Requests) != 3 {
		t.Errorf("expected 3 requests in batch, got %d", len(mockService.lastBatchRequest.Requests))
	}

	if len(resp.Responses) != 3 {
		t.Fatalf("expected 3 responses, got %d", len(resp.Responses))
	}

	for _, refID := range []string{"A", "B", "C"} {
		response, ok := resp.Responses[refID]
		if !ok {
			t.Errorf("expected response for %q", refID)
			continue
		}
		if response.Error != nil {
			t.Errorf("unexpected error for %s: %v", refID, response.Error)
		}
	}
}

func TestBatchQueryNoticesCappedMaxDataPoints(t *testing.T) {
	mockService := &mockComputeService{}
	mockService.batchComputeResponse = computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{
			createMockArrowComputeResult([]float64{1.0, 2.0}),
			createMockArrowComputeResult([]float64{3.0, 4.0}),
		},
	}
	ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})
	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}
	queries := []backend.DataQuery{
		{RefID: "A", JSON: mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp1", DataScopeName: "ds1"}), TimeRange: timeRange, MaxDataPoints: 43200},
		{RefID: "B", JSON: mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.2", Channel: "temp2", DataScopeName: "ds1"}), TimeRange: timeRange, MaxDataPoints: 800},
	}

	resp, err := ds.QueryData(context.Background(), newQueryRequest(queries))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := *summarizeSeriesFromNode(t, mockService.lastBatchRequest.Requests[0].Node).Buckets; got != maxPointsPerQuery {
		t.Errorf("A buckets = %d, want %d", got, maxPointsPerQuery)
	}
	noticeCount := func(refID string) int {
		if meta := resp.Responses[refID].Frames[0].Meta; meta != nil {
			return len(meta.Notices)
		}
		return 0
	}
	if got := noticeCount("A"); got != 1 {
		t.Errorf("A notices = %d, want 1", got)
	}
	if got := noticeCount("B"); got != 0 {
		t.Errorf("B notices = %d, want 0", got)
	}
}

func row(key, op string, values ...string) TagFilter {
	return TagFilter{Key: key, Operator: op, Values: values}
}

// batchSizes returns the number of subrequests in each batch call the mock received.
func batchSizes(mock *mockComputeService) []int {
	var sizes []int
	for _, req := range mock.batchRequests {
		sizes = append(sizes, len(req.Requests))
	}
	return sizes
}

// argCheckService answers every log request with two lines that have a host arg, or with no lines
// when the request names one of missing.
func argCheckService(missing ...string) *mockComputeService {
	lines := createMockPagedLogResult([]string{"a", "b"}, []map[string]string{{"host": "h1"}, {"host": "h1"}}, nil)
	empty := createMockPagedLogResult(nil, nil, nil)
	return &mockComputeService{batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
		results := make([]computeapi.ComputeWithUnitsResult, len(req.Requests))
		for i, r := range req.Requests {
			body := string(mustMarshal(r))
			results[i] = lines
			if slices.ContainsFunc(missing, func(arg string) bool { return strings.Contains(body, `"literal":"`+arg+`"`) }) {
				results[i] = empty
			}
		}
		return computeapi.BatchComputeWithUnitsResponse{Results: results}, nil
	}}
}

// leftOutArgs returns a frame's notice texts and the args it reports missing.
func leftOutArgs(frame *data.Frame) (notices, missing []string) {
	if frame.Meta == nil {
		return nil, nil
	}
	for _, n := range frame.Meta.Notices {
		notices = append(notices, n.Text)
	}
	if custom, ok := frame.Meta.Custom.(map[string]any); ok {
		missing, _ = custom["missingAdHocArgs"].([]string)
	}
	return notices, missing
}

func TestContradictoryTagFiltersAreNoDataWithoutARequest(t *testing.T) {
	tests := []struct {
		name      string
		filters   []TagFilter
		wantEmpty bool
		dataType  string
		// scope, when set, reads from an asset with this data scope instead of a dataset.
		scope string
	}{
		{"disjoint equals", []TagFilter{row("vehicle", "=", "a"), row("vehicle", "=", "b", "c")}, true, "", ""},
		{"equals all excluded", []TagFilter{row("vehicle", "=", "a", "b"), row("vehicle", "!=", "b", "a")}, true, "", ""},
		{"equals excluded across rows", []TagFilter{row("vehicle", "=", "a", "b"), row("vehicle", "!=", "a"), row("vehicle", "!=", "b")}, true, "", ""},
		{"several keys, one contradicting", []TagFilter{row("site", "=", "x"), row("vehicle", "=", "a"), row("vehicle", "=", "b")}, true, "", ""},
		{"equals with no values", []TagFilter{row("vehicle", "=")}, true, "", ""},
		{"overlapping equals", []TagFilter{row("vehicle", "=", "a"), row("vehicle", "=", "a", "b")}, false, "", ""},
		{"equals partly excluded", []TagFilter{row("vehicle", "=", "a", "b"), row("vehicle", "!=", "b")}, false, "", ""},
		{"different keys", []TagFilter{row("vehicle", "=", "a"), row("site", "=", "b")}, false, "", ""},
		{"only not-equals", []TagFilter{row("vehicle", "!=", "a")}, false, "", ""},
		{"log query", []TagFilter{row("vehicle", "=", "a"), row("vehicle", "=", "b")}, false, ChannelDataTypeLog, ""},
		{"typed scope contradicts the asset's", []TagFilter{row("DATA_SCOPE", "=", "other")}, true, "", "ds1"},
		{"typed scope excludes the asset's", []TagFilter{row("DATA_SCOPE", "!=", "ds1")}, true, "", "ds1"},
		{"typed scope matches the asset's", []TagFilter{row("DATA_SCOPE", "=", "ds1", "other")}, false, "", "ds1"},
		{"typed asset contradicts the query's", []TagFilter{row("ASSET_RID", "=", "ri.nominal.main.asset.2")}, true, "", "ds1"},
		{"typed asset matches the query's", []TagFilter{row("ASSET_RID", "=", "ri.nominal.main.asset.1")}, false, "", "ds1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockService := &mockComputeService{batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
				return makeBatchComputeWithUnitsResponse(len(req.Requests)), nil
			}}
			ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})
			timeRange := backend.TimeRange{From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)}
			filtered := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.abc", Channel: "speed", ChannelDataType: cmp.Or(tt.dataType, ChannelDataTypeNumeric), TagFilters: tt.filters}
			if tt.scope != "" {
				filtered.DatasetRid, filtered.AssetRid, filtered.DataScopeName = "", "ri.nominal.main.asset.1", tt.scope
			}
			plain := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.abc", Channel: "temp", ChannelDataType: ChannelDataTypeNumeric}
			resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{
				{RefID: "A", JSON: mustMarshal(filtered), TimeRange: timeRange, MaxDataPoints: 100},
				{RefID: "B", JSON: mustMarshal(plain), TimeRange: timeRange, MaxDataPoints: 100},
			}))
			if err != nil {
				t.Fatal(err)
			}
			for refID, r := range resp.Responses {
				// The mock answers log queries with a numeric result, which they cannot decode.
				if r.Error != nil && (refID != "A" || tt.dataType != ChannelDataTypeLog) {
					t.Fatalf("%s: unexpected error %v", refID, r.Error)
				}
			}
			sent := 0
			for _, req := range mockService.batchRequests {
				sent += len(req.Requests)
			}
			if tt.dataType == ChannelDataTypeLog {
				if sent != 2 {
					t.Errorf("sent %d queries, want both", sent)
				}
				return
			}
			a := resp.Responses["A"].Frames[0]
			if tt.wantEmpty {
				if want, _ := noMatchNotice(filtered); sent != 1 || len(a.Fields) != 0 || len(a.Meta.Notices) != 1 || a.Meta.Notices[0] != want {
					t.Errorf("sent %d, fields %d, notices %+v, want 1 sent, no fields, [%+v]", sent, len(a.Fields), a.Meta, want)
				}
			} else if sent != 2 {
				t.Errorf("sent %d queries, want both", sent)
			}
			if len(resp.Responses["B"].Frames[0].Fields) == 0 {
				t.Error("the unfiltered query lost its data")
			}
		})
	}
}

// answerBySize answers every batch call with one result per request, which suits calls made in any order.
func answerBySize(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
	return makeBatchComputeWithUnitsResponse(len(req.Requests)), nil
}

func TestBatchQueryChunksAtSubrequestLimit(t *testing.T) {
	mockService := &mockComputeService{batchComputeFunc: answerBySize}
	ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})

	req := newBatchQueryRequest(2*maxBatchComputeSubrequests + 1)
	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got, want := slices.Sorted(slices.Values(batchSizes(mockService))), []int{1, maxBatchComputeSubrequests, maxBatchComputeSubrequests}; !slices.Equal(got, want) {
		t.Fatalf("compute calls carried %v queries, want %v", got, want)
	}
	for _, q := range req.Queries {
		if response := resp.Responses[q.RefID]; response.Error != nil || len(response.Frames) == 0 {
			t.Fatalf("%s: error %v, %d frames; want its result", q.RefID, response.Error, len(response.Frames))
		}
	}
}

// One request makes at most maxComputeCallsInFlight compute calls at once, across chunks, log pages
// and split queries.
func TestComputeCallsInFlight(t *testing.T) {
	logQuery := backend.DataQuery{RefID: "L", TimeRange: splitTestRange,
		JSON: mustMarshal(NominalQueryModel{DatasetRid: splitTestDataset, Channel: "events", ChannelDataType: ChannelDataTypeLog})}
	panel := []backend.DataQuery{splitQuery("S1", []string{AggMean}, 1000, "unit"), splitQuery("S2", []string{AggMean}, 1000, "unit"),
		splitQuery("S3", []string{AggMean}, 1000, "site"), logQuery}
	panel = append(panel, makeBatchableQueries(maxBatchComputeSubrequests+1, splitTestRange)...)
	tests := []struct {
		name    string
		queries []backend.DataQuery
	}{
		{"chunks", makeBatchableQueries(5*maxBatchComputeSubrequests, splitTestRange)},
		{"split, log and other queries", panel},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var inFlight, most atomic.Int32
			compute := &mockComputeService{batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
				n := inFlight.Add(1)
				defer inFlight.Add(-1)
				for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
				}
				// Long enough for calls that may overlap to do so.
				time.Sleep(30 * time.Millisecond)
				return answerBySize(req)
			}}
			ds := splitTestDatasource(splitTags(map[string]int{"unit": 2, "site": 2}, nil, nil), compute)
			if _, err := ds.QueryData(context.Background(), newQueryRequest(tt.queries)); err != nil {
				t.Fatal(err)
			}
			if got := most.Load(); got != maxComputeCallsInFlight {
				t.Fatalf("at most %d compute calls ran at once, want %d", got, maxComputeCallsInFlight)
			}
		})
	}
}

const (
	typeTestAsset1   = "ri.scout.main.asset.types1"
	typeTestAsset2   = "ri.scout.main.asset.types2"
	typeTestDataset1 = "ri.catalog.main.dataset.types1"
	typeTestDataset2 = "ri.catalog.main.dataset.types2"
)

// channelTypeTest is a data source whose two assets each have a string channel "state" and a numeric
// channel "temp", and that counts the calls each QueryData makes to Nominal.
type channelTypeTest struct {
	ds           *Datasource
	url          string
	assetFetches *atomic.Int64
	metadata     *mockChannelMetadata
	compute      *mockComputeService
}

func newChannelTypeTest(t *testing.T) *channelTypeTest {
	scope := func(dataset string) []AssetDataScope {
		return []AssetDataScope{{DataScopeName: "default", DataSource: AssetDataSource{Type: "dataset", Dataset: new(dataset)}}}
	}
	server, assetFetches := newCountingAssetServer(t, map[string]SingleAssetResponse{
		typeTestAsset1: {Rid: typeTestAsset1, DataScopes: scope(typeTestDataset1)},
		typeTestAsset2: {Rid: typeTestAsset2, DataScopes: scope(typeTestDataset2)},
	}, nil)
	t.Cleanup(server.Close)
	metadata := &mockChannelMetadata{types: map[string]api.SeriesDataType_Value{
		typeTestDataset1 + "/state": api.SeriesDataType_STRING,
		typeTestDataset1 + "/temp":  api.SeriesDataType_DOUBLE,
		typeTestDataset2 + "/state": api.SeriesDataType_STRING,
		typeTestDataset2 + "/temp":  api.SeriesDataType_DOUBLE,
	}}
	compute := newEnumCompute()
	ds := withCatalog(&Datasource{computeService: compute, channelMetadata: metadata, resourceHTTPClient: server.Client()})
	return &channelTypeTest{ds: ds, url: server.URL, assetFetches: assetFetches, metadata: metadata, compute: compute}
}

// newEnumCompute answers every compute request with a string series.
func newEnumCompute() *mockComputeService {
	return &mockComputeService{batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
		results := make([]computeapi.ComputeWithUnitsResult, len(req.Requests))
		for i := range results {
			results[i] = createMockEnumComputeResult("idle")
		}
		return computeapi.BatchComputeWithUnitsResponse{Results: results}, nil
	}}
}

// queryKinds runs the queries in one QueryData and returns the series kind compute received for each.
func queryKinds(t *testing.T, ds *Datasource, url string, compute *mockComputeService, models ...NominalQueryModel) []string {
	t.Helper()
	queries := make([]backend.DataQuery, len(models))
	for i, model := range models {
		queries[i] = backend.DataQuery{RefID: strconv.Itoa(i), JSON: mustMarshal(model), TimeRange: backend.TimeRange{
			From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
		}}
	}
	if _, err := ds.QueryData(context.Background(), newQueryRequestForURL(url, queries)); err != nil {
		t.Fatalf("QueryData: %v", err)
	}
	compute.mu.Lock()
	defer compute.mu.Unlock()
	var kinds []string
	for _, r := range compute.lastBatchRequest.Requests {
		kinds = append(kinds, seriesKind(t, summarizeSeriesFromNode(t, r.Node).Input))
	}
	return kinds
}

// A query keeps its saved channel type unless a variable picked its channel or source, or it has
// none. The others share one asset lookup and one channel metadata call, cached for the next refresh.
func TestQueryDataLooksUpChannelTypesOnlyWhenNeeded(t *testing.T) {
	templatedChannel := templateSources{Channel: "$channel"}
	query := func(asset, channel, saved string, sources templateSources) NominalQueryModel {
		return NominalQueryModel{AssetRid: asset, DataScopeName: "default", Channel: channel, ChannelDataType: saved, TemplateSources: sources}
	}
	tests := []struct {
		name             string
		queries          []NominalQueryModel
		wantKinds        []string
		wantAssetFetches int64
		wantLookups      [][]string
	}{
		{
			name: "saved types",
			queries: []NominalQueryModel{
				query(typeTestAsset1, "state", "string", templateSources{}),
				query(typeTestAsset1, "temp", "numeric", templateSources{}),
				query(typeTestAsset2, "state", "numeric", templateSources{}),
			},
			wantKinds: []string{"enum", "numeric", "numeric"},
		},
		{
			name: "templated channels",
			queries: []NominalQueryModel{
				query(typeTestAsset1, "state", "numeric", templatedChannel),
				query(typeTestAsset1, "temp", "numeric", templatedChannel),
				query(typeTestAsset2, "state", "numeric", templatedChannel),
				query(typeTestAsset2, "temp", "string", templateSources{}),
			},
			wantKinds:        []string{"enum", "numeric", "enum", "enum"},
			wantAssetFetches: 1,
			wantLookups:      [][]string{{typeTestDataset1 + "/state", typeTestDataset1 + "/temp", typeTestDataset2 + "/state"}},
		},
		{
			name:             "templated source",
			queries:          []NominalQueryModel{query(typeTestAsset1, "state", "numeric", templateSources{AssetRid: "$asset"})},
			wantKinds:        []string{"enum"},
			wantAssetFetches: 1,
			wantLookups:      [][]string{{typeTestDataset1 + "/state"}},
		},
		{
			name: "no saved type",
			queries: []NominalQueryModel{
				query(typeTestAsset1, "state", "", templateSources{}),
				query(typeTestAsset1, "missing", "", templateSources{}),
			},
			wantKinds:        []string{"enum", "numeric"},
			wantAssetFetches: 1,
			wantLookups:      [][]string{{typeTestDataset1 + "/state", typeTestDataset1 + "/missing"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newChannelTypeTest(t)
			for refresh := range 2 {
				if got := queryKinds(t, c.ds, c.url, c.compute, tt.queries...); !slices.Equal(got, tt.wantKinds) {
					t.Fatalf("refresh %d: compute series kinds = %v, want %v", refresh, got, tt.wantKinds)
				}
			}
			if got := c.assetFetches.Load(); got != tt.wantAssetFetches {
				t.Errorf("asset lookups = %d, want %d", got, tt.wantAssetFetches)
			}
			if got := c.metadata.calls(); !reflect.DeepEqual(got, tt.wantLookups) {
				t.Errorf("channel metadata calls = %v, want %v", got, tt.wantLookups)
			}
		})
	}
}

// A slow lookup holds the query for channelTypeWait at most. It then runs with its saved type, and
// the lookup still fills the cache for the next refresh.
func TestQueryDataUsesSavedTypeWhenLookupIsSlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const datasetRid = "ri.catalog.main.dataset.slow"
		metadata := &mockChannelMetadata{
			types: map[string]api.SeriesDataType_Value{datasetRid + "/state": api.SeriesDataType_STRING},
			wait:  func(context.Context) { time.Sleep(10 * time.Second) },
		}
		// No results, so nothing is decoded here: the Arrow decoder's shared pools must not start
		// inside the bubble.
		compute := &mockComputeService{}
		ds := withCatalog(&Datasource{computeService: compute, channelMetadata: metadata})
		model := NominalQueryModel{DatasetRid: datasetRid, Channel: "state", ChannelDataType: "numeric", TemplateSources: templateSources{Channel: "$channel"}}

		start := time.Now()
		if got := queryKinds(t, ds, "", compute, model); !slices.Equal(got, []string{"numeric"}) {
			t.Fatalf("kinds during a slow lookup = %v, want the saved numeric", got)
		}
		if waited := time.Since(start); waited != channelTypeWait {
			t.Errorf("waited %v for the lookup, want %v", waited, channelTypeWait)
		}
		time.Sleep(10 * time.Second)
		if got := queryKinds(t, ds, "", compute, model); !slices.Equal(got, []string{"enum"}) {
			t.Fatalf("kinds after the lookup finished = %v, want enum", got)
		}
		if got := len(metadata.calls()); got != 1 {
			t.Errorf("channel metadata calls = %d, want 1", got)
		}
	})
}

// When compute rejects a query sent with its unchecked saved type, the channel's type is looked up
// and the query runs once more with it, in one batch with any others.
func TestQueryDataRetriesQueriesWithAWrongSavedType(t *testing.T) {
	const dataset = "ri.catalog.main.dataset.heal"
	metadataTypes := map[string]api.SeriesDataType_Value{
		dataset + "/state":  api.SeriesDataType_STRING,
		dataset + "/temp":   api.SeriesDataType_DOUBLE,
		dataset + "/events": api.SeriesDataType_LOG,
		dataset + "/pose":   api.SeriesDataType_STRUCT,
		dataset + "/tags":   api.SeriesDataType_STRING_ARRAY,
		dataset + "/joints": api.SeriesDataType_DOUBLE_ARRAY,
		dataset + "/clip":   api.SeriesDataType_VIDEO,
		dataset + "/flaky":  api.SeriesDataType_STRING,
		dataset + "/odd":    api.SeriesDataType_DOUBLE,
	}
	// The series kind compute accepts for each channel. It rejects any other kind, and every kind for
	// a channel not listed. It reads pose only through a field and tags only through an element.
	accepts := map[string]string{"state": "enum", "temp": "numeric", "events": "log", "pose": "numeric", "tags": "enum", "joints": "array"}
	readThrough := map[string]string{"pose": "extractFromStruct", "tags": "select1dArrayIndex", "joints": "selectNumeric1dArray"}
	query := func(channel, saved string) NominalQueryModel {
		return NominalQueryModel{DatasetRid: dataset, Channel: channel, ChannelDataType: saved}
	}
	tagsElement := query("tags", "string")
	allJoints := query("joints", "numeric")
	allJoints.ArrayAllElements = true
	tagsElement.ArrayIndex = "2"
	poseField := query("pose", "numeric")
	poseField.StructFieldPath = "meta.span.max"
	templated := query("flaky", "numeric")
	templated.TemplateSources = templateSources{Channel: "$channel"}
	fill := make([]NominalQueryModel, maxBatchComputeSubrequests)
	for i := range fill {
		fill[i] = query("temp", "numeric")
	}
	tests := []struct {
		name             string
		queries          []NominalQueryModel
		failedLookups    int               // how many metadata calls fail first
		cancelAfterFirst bool              // the request ends once the first compute call returns
		wantErrs         map[string]string // RefID to a part of its error; none means success
		wantNotices      map[string]string // RefID to the info notice on its first frame
		wantBatches      []int             // requests in each compute call
		wantLookups      [][]string
	}{
		{
			name:        "wrong saved types",
			queries:     []NominalQueryModel{query("state", "numeric"), query("temp", "string")},
			wantBatches: []int{2, 2},
			wantLookups: [][]string{{dataset + "/state", dataset + "/temp"}},
		},
		{
			name:        "log channel",
			queries:     []NominalQueryModel{query("events", "string")},
			wantBatches: []int{1, 1},
			wantLookups: [][]string{{dataset + "/events"}},
		},
		{
			name:        "first run in two chunks",
			queries:     append(slices.Clone(fill), query("state", "numeric")),
			wantBatches: []int{maxBatchComputeSubrequests, 1, 1},
			wantLookups: [][]string{{dataset + "/state"}},
		},
		{
			name:        "only unchecked queries are retried",
			queries:     []NominalQueryModel{templated, query("state", "numeric")},
			wantErrs:    map[string]string{"0": "Channel `flaky` is not a string channel."},
			wantBatches: []int{2, 1},
			wantLookups: [][]string{{dataset + "/flaky"}, {dataset + "/state"}},
		},
		{
			name:          "failed first lookup",
			queries:       []NominalQueryModel{query("state", "")},
			failedLookups: 1,
			wantBatches:   []int{1, 1},
			wantLookups:   [][]string{{dataset + "/state"}, {dataset + "/state"}},
		},
		{
			name:          "untyped query on a numeric channel",
			queries:       []NominalQueryModel{query("odd", "")},
			failedLookups: 1,
			wantErrs:      map[string]string{"0": "Channel `odd` is not a numeric channel."},
			wantBatches:   []int{1},
			wantLookups:   [][]string{{dataset + "/odd"}, {dataset + "/odd"}},
		},
		{
			name:        "unsupported channel",
			queries:     []NominalQueryModel{query("clip", "numeric")},
			wantErrs:    map[string]string{"0": "Channel `clip` is saved as a numeric channel, but it is a video channel."},
			wantBatches: []int{1},
			wantLookups: [][]string{{dataset + "/clip"}},
		},
		{
			name:        "array channel without an index",
			queries:     []NominalQueryModel{query("tags", "numeric")},
			wantNotices: map[string]string{"0": "Channel `tags` is an array channel; reading element 0. Set an index to read another."},
			wantBatches: []int{1, 1},
			wantLookups: [][]string{{dataset + "/tags"}},
		},
		{
			// The retry reads the whole array over gRPC.
			name:        "array channel read whole gets no element notice",
			queries:     []NominalQueryModel{allJoints},
			wantBatches: []int{1},
			wantLookups: [][]string{{dataset + "/joints"}},
		},
		{
			name:        "array channel with an index",
			queries:     []NominalQueryModel{tagsElement},
			wantBatches: []int{1, 1},
			wantLookups: [][]string{{dataset + "/tags"}},
		},
		{
			name:        "struct channel with a field path",
			queries:     []NominalQueryModel{poseField},
			wantBatches: []int{1, 1},
			wantLookups: [][]string{{dataset + "/pose"}},
		},
		{
			name:        "struct channel without a field path",
			queries:     []NominalQueryModel{query("pose", "numeric")},
			wantErrs:    map[string]string{"0": "Channel `pose` is a struct channel. Set a field path to read one of its fields."},
			wantBatches: []int{1},
			wantLookups: [][]string{{dataset + "/pose"}},
		},
		{
			name:        "retry rejected too",
			queries:     []NominalQueryModel{query("flaky", "numeric")},
			wantErrs:    map[string]string{"0": "Channel `flaky` is saved as a numeric channel, but it is a string channel."},
			wantBatches: []int{1, 1},
			wantLookups: [][]string{{dataset + "/flaky"}},
		},
		{
			name:        "channel not found",
			queries:     []NominalQueryModel{query("gone", "numeric")},
			wantErrs:    map[string]string{"0": "Channel `gone` is not a numeric channel."},
			wantBatches: []int{1},
			wantLookups: [][]string{{dataset + "/gone"}},
		},
		{
			name:             "request ends after the first run",
			queries:          []NominalQueryModel{query("state", "numeric")},
			cancelAfterFirst: true,
			wantErrs:         map[string]string{"0": "Channel `state` is not a numeric channel."},
			wantBatches:      []int{1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			compute := &mockComputeService{batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
				if tt.cancelAfterFirst {
					defer cancel()
				}
				results := make([]computeapi.ComputeWithUnitsResult, len(req.Requests))
				for i, r := range req.Requests {
					node := string(mustMarshal(r.Node))
					kind := "log"
					if !strings.Contains(node, `"type":"log"`) {
						kind = seriesKind(t, summarizeSeriesFromNode(t, r.Node).Input)
					}
					results[i] = createMockErrorResult(400, "Compute:ChannelHasWrongType")
					for channel, accepted := range accepts {
						if kind != accepted || !strings.Contains(node, strconv.Quote(channel)) ||
							!strings.Contains(node, readThrough[channel]) {
							continue
						}
						switch kind {
						case "log":
							results[i] = createMockPagedLogResult([]string{"started"}, []map[string]string{{}}, nil)
						case "numeric":
							results[i] = createMockArrowComputeResult([]float64{1})
						default:
							results[i] = createMockEnumComputeResult("idle")
						}
					}
				}
				return computeapi.BatchComputeWithUnitsResponse{Results: results}, nil
			}}
			metadata := &mockChannelMetadata{types: metadataTypes, failCalls: tt.failedLookups}
			ds := withCatalog(&Datasource{computeService: compute, channelMetadata: metadata})
			withComputeService(t, ds, &fakeComputeService{answer: answerArrays(2, arrayOutcome([]float64{1, 2}))})
			queries := make([]backend.DataQuery, len(tt.queries))
			for i, model := range tt.queries {
				queries[i] = backend.DataQuery{RefID: strconv.Itoa(i), JSON: mustMarshal(model)}
			}
			// Execute rather than QueryData, which reports a cancelled request as a whole.
			resp := newTestQueryExecution(ds, nil).Execute(ctx, queries)
			for _, q := range queries {
				got, want := resp.Responses[q.RefID], tt.wantErrs[q.RefID]
				switch {
				case want == "" && got.Error != nil:
					t.Errorf("%s: error %v, want success", q.RefID, got.Error)
				case want != "" && (got.Error == nil || !strings.Contains(got.Error.Error(), want) || got.Status != backend.StatusBadRequest):
					t.Errorf("%s: response %d %v, want a 400 containing %q", q.RefID, got.Status, got.Error, want)
				}
				var notices []string
				for _, f := range got.Frames {
					if f.Meta != nil {
						for _, n := range f.Meta.Notices {
							if n.Severity == data.NoticeSeverityInfo {
								notices = append(notices, n.Text)
							}
						}
					}
				}
				if want := tt.wantNotices[q.RefID]; !slices.Equal(notices, slices.DeleteFunc([]string{want}, func(s string) bool { return s == "" })) {
					t.Errorf("%s: info notices %q, want %q", q.RefID, notices, want)
				}
			}
			// Chunks run concurrently, so the calls can come in any order.
			batches := slices.Sorted(slices.Values(batchSizes(compute)))
			if !slices.Equal(batches, slices.Sorted(slices.Values(tt.wantBatches))) {
				t.Errorf("compute batches = %v, want %v", batches, tt.wantBatches)
			}
			if got := metadata.calls(); !reflect.DeepEqual(got, tt.wantLookups) {
				t.Errorf("channel metadata calls = %v, want %v", got, tt.wantLookups)
			}
		})
	}
}

// Queries on several runs look them up in one call. A single run keeps its single lookup.
func TestQueryDataLooksUpRunsTogether(t *testing.T) {
	const runC = "ri.scout.main.run.c"
	tests := []struct {
		name              string
		runs              []string
		wantGet, wantGets int32
	}{
		{"several runs", []string{testRunA, runC, testRunA}, 0, 1},
		{"one run", []string{testRunA, testRunA}, 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := &fakeRunService{runs: map[string]*runv1.Run{
				testRunA: {Rid: testRunA, Assets: []string{testAssetA}},
				runC:     {Rid: runC, Assets: []string{testAssetA}},
			}}
			compute := newEnumCompute()
			ds := withRunService(t, withCatalog(&Datasource{computeService: compute}), service)
			var models []NominalQueryModel
			for _, run := range tt.runs {
				models = append(models, NominalQueryModel{RunRid: run, DataScopeName: "default", Channel: "state", ChannelDataType: "string"})
			}
			if got := queryKinds(t, ds, "", compute, models...); len(got) != len(models) {
				t.Fatalf("compute requests = %d, want %d", len(got), len(models))
			}
			if got, gets := service.getCalls.Load(), service.getRunsCalls.Load(); got != tt.wantGet || gets != tt.wantGets {
				t.Errorf("run lookups = %d single and %d batch, want %d and %d", got, gets, tt.wantGet, tt.wantGets)
			}
		})
	}
}

func TestBatchQueryChunkTransportErrorOnlyFailsThatChunk(t *testing.T) {
	mockService := &mockComputeService{batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
		if len(req.Requests) == 1 {
			return computeapi.BatchComputeWithUnitsResponse{}, fmt.Errorf("API error: service unavailable")
		}
		return answerBySize(req)
	}}

	ds := withCatalog(&Datasource{
		settings:       testDatasourceSettings(),
		computeService: mockService,
	})

	req := newBatchQueryRequest(maxBatchComputeSubrequests + 1)

	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if mockService.batchComputeCalls != 2 {
		t.Fatalf("expected 2 batch compute calls, got %d", mockService.batchComputeCalls)
	}

	for i := 0; i < maxBatchComputeSubrequests; i++ {
		refID := fmt.Sprintf("Q%03d", i)
		response := resp.Responses[refID]
		if response.Error != nil {
			t.Fatalf("expected success for %s, got %v", refID, response.Error)
		}
	}

	failedChunkRefID := fmt.Sprintf("Q%03d", maxBatchComputeSubrequests)
	failedChunkResponse := resp.Responses[failedChunkRefID]
	if failedChunkResponse.Error == nil {
		t.Fatalf("expected error for %s, got nil", failedChunkRefID)
	}
	if !strings.Contains(failedChunkResponse.Error.Error(), "Batch compute failed") {
		t.Fatalf("expected batch failure message for %s, got %v", failedChunkRefID, failedChunkResponse.Error)
	}
}

func TestBatchQueryMixedWithInvalidQuery(t *testing.T) {
	mockService := &mockComputeService{}

	mockService.batchComputeResponse = computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{
			createMockArrowComputeResult([]float64{1.0, 2.0}),
			createMockArrowComputeResult([]float64{3.0, 4.0}),
		},
	}

	ds := withCatalog(&Datasource{
		settings:       testDatasourceSettings(),
		computeService: mockService,
	})

	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}

	queries := []backend.DataQuery{
		{
			RefID:     "A",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp1", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "B",
			JSON:      mustMarshal(NominalQueryModel{Channel: "temp"}), // no source, fails validation
			TimeRange: timeRange,
		},
		{
			RefID:     "C",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.2", Channel: "temp2", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
	}

	req := newQueryRequest(queries)

	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if mockService.batchComputeCalls != 1 {
		t.Errorf("expected 1 batch compute call, got %d", mockService.batchComputeCalls)
	}

	if len(mockService.lastBatchRequest.Requests) != 2 {
		t.Errorf("expected 2 requests in batch, got %d", len(mockService.lastBatchRequest.Requests))
	}

	if len(resp.Responses) != 3 {
		t.Fatalf("expected 3 responses, got %d", len(resp.Responses))
	}

	if respB := resp.Responses["B"]; respB.Error == nil || respB.Status != backend.StatusBadRequest {
		t.Errorf("B = status %d, error %v; want a 400 validation error", respB.Status, respB.Error)
	}
}

func TestBatchQueryError(t *testing.T) {
	mockService := &mockComputeService{
		batchComputeError: fmt.Errorf("API error: service unavailable"),
	}

	ds := withCatalog(&Datasource{
		settings:       testDatasourceSettings(),
		computeService: mockService,
	})

	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}

	queries := []backend.DataQuery{
		{
			RefID:     "A",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp1", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "B",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.2", Channel: "temp2", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
	}

	req := newQueryRequest(queries)

	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, refID := range []string{"A", "B"} {
		response, ok := resp.Responses[refID]
		if !ok {
			t.Errorf("expected response for %q", refID)
			continue
		}
		if response.Error == nil {
			t.Errorf("expected error for %s, got nil", refID)
		}
		if !strings.Contains(response.Error.Error(), "Batch compute failed") {
			t.Errorf("expected batch error message for %s, got: %v", refID, response.Error)
		}
	}
}

func TestBatchQueryWithPartialErrors(t *testing.T) {
	mockService := &mockComputeService{}

	mockService.batchComputeResponse = computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{
			createMockArrowComputeResult([]float64{1.0, 2.0, 3.0}), // Query A: Success
			createMockErrorResult(404, "CHANNEL_NOT_FOUND"),        // Query B: Error
			createMockArrowComputeResult([]float64{7.0, 8.0, 9.0}), // Query C: Success
		},
	}

	ds := withCatalog(&Datasource{
		settings:       testDatasourceSettings(),
		computeService: mockService,
	})

	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}

	queries := []backend.DataQuery{
		{
			RefID:     "A",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp1", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "B",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.2", Channel: "nonexistent", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "C",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.3", Channel: "temp3", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
	}

	req := newQueryRequest(queries)

	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(resp.Responses) != 3 {
		t.Fatalf("expected 3 responses, got %d", len(resp.Responses))
	}

	respA := resp.Responses["A"]
	if respA.Error != nil {
		t.Errorf("expected no error for A, got: %v", respA.Error)
	}
	if len(respA.Frames) != 1 {
		t.Errorf("expected 1 frame for A, got %d", len(respA.Frames))
	}

	respB := resp.Responses["B"]
	if respB.Error == nil {
		t.Error("expected error for B, got nil")
	} else {
		if !strings.Contains(respB.Error.Error(), "Compute error") {
			t.Errorf("expected 'Compute error' in message for B, got: %v", respB.Error)
		}
		if !strings.Contains(respB.Error.Error(), "CHANNEL_NOT_FOUND") {
			t.Errorf("expected error type 'CHANNEL_NOT_FOUND' in message for B, got: %v", respB.Error)
		}
		if !strings.Contains(respB.Error.Error(), "404") {
			t.Errorf("expected error code '404' in message for B, got: %v", respB.Error)
		}
	}

	respC := resp.Responses["C"]
	if respC.Error != nil {
		t.Errorf("expected no error for C, got: %v", respC.Error)
	}
	if len(respC.Frames) != 1 {
		t.Errorf("expected 1 frame for C, got %d", len(respC.Frames))
	}
}

func TestBatchQueryWithMissingResults(t *testing.T) {
	mockService := &mockComputeService{}

	mockService.batchComputeResponse = computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{
			createMockArrowComputeResult([]float64{1.0, 2.0, 3.0}),
			createMockArrowComputeResult([]float64{4.0, 5.0, 6.0}),
			// Missing third result
		},
	}

	ds := withCatalog(&Datasource{
		settings:       testDatasourceSettings(),
		computeService: mockService,
	})

	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}

	queries := []backend.DataQuery{
		{
			RefID:     "A",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp1", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "B",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.2", Channel: "temp2", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "C",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.3", Channel: "temp3", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
	}

	req := newQueryRequest(queries)

	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(resp.Responses) != 3 {
		t.Fatalf("expected 3 responses, got %d", len(resp.Responses))
	}

	respA := resp.Responses["A"]
	if respA.Error != nil {
		t.Errorf("expected no error for A, got: %v", respA.Error)
	}
	if len(respA.Frames) != 1 {
		t.Errorf("expected 1 frame for A, got %d", len(respA.Frames))
	}

	respB := resp.Responses["B"]
	if respB.Error != nil {
		t.Errorf("expected no error for B, got: %v", respB.Error)
	}
	if len(respB.Frames) != 1 {
		t.Errorf("expected 1 frame for B, got %d", len(respB.Frames))
	}

	respC := resp.Responses["C"]
	if respC.Error == nil {
		t.Error("expected error for C due to missing result, got nil")
	} else if !strings.Contains(respC.Error.Error(), "Missing result in batch response") {
		t.Errorf("expected 'Missing result in batch response' error for C, got: %v", respC.Error)
	}
}

func TestBatchQueryWithExtraResultsIgnoresExtras(t *testing.T) {
	mockService := &mockComputeService{
		batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
			Results: []computeapi.ComputeWithUnitsResult{
				createMockArrowComputeResult([]float64{1.0, 2.0, 3.0}),
				createMockArrowComputeResult([]float64{4.0, 5.0, 6.0}),
				createMockArrowComputeResult([]float64{7.0, 8.0, 9.0}),
				createMockArrowComputeResult([]float64{10.0, 11.0, 12.0}),
			},
		},
	}

	ds := withCatalog(&Datasource{
		settings:       testDatasourceSettings(),
		computeService: mockService,
	})

	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}
	queries := []backend.DataQuery{
		{
			RefID:     "A",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp1", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "B",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.2", Channel: "temp2", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "C",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.3", Channel: "temp3", DataScopeName: "ds1"}),
			TimeRange: timeRange,
		},
	}

	req := newQueryRequest(queries)

	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(mockService.lastBatchRequest.Requests) != len(queries) {
		t.Fatalf("expected %d compute requests, got %d", len(queries), len(mockService.lastBatchRequest.Requests))
	}
	if len(resp.Responses) != len(queries) {
		t.Fatalf("expected %d responses, got %d", len(queries), len(resp.Responses))
	}
	expectedFirst := map[string]float64{"A": 1.0, "B": 4.0, "C": 7.0}
	for _, q := range queries {
		response := resp.Responses[q.RefID]
		if response.Error != nil {
			t.Fatalf("expected no error for %s, got %v", q.RefID, response.Error)
		}
		if len(response.Frames) != 1 {
			t.Fatalf("expected 1 frame for %s, got %d", q.RefID, len(response.Frames))
		}
		if v := response.Frames[0].Fields[1].At(0); v != expectedFirst[q.RefID] {
			t.Fatalf("expected %s first value %v, got %v", q.RefID, expectedFirst[q.RefID], v)
		}
	}
}

func TestMixedLogNumericParallelBatch(t *testing.T) {
	// Call order is nondeterministic under parallel batches, so match each
	// request to its response by inspecting it.
	logResponse := computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{
			createMockPagedLogResult([]string{"log entry"}, []map[string]string{{"k": "v"}}, nil),
		},
	}
	numericResponse := computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{
			createMockArrowComputeResult([]float64{1.0, 2.0}),
		},
	}
	mockService := &mockComputeService{
		batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
			// Log requests carry the "log" series type, numeric ones "numeric".
			reqJSON, _ := json.Marshal(req)
			if strings.Contains(string(reqJSON), `"type":"log"`) {
				return logResponse, nil
			}
			return numericResponse, nil
		},
	}

	ds := withCatalog(&Datasource{
		settings:       testDatasourceSettings(),
		computeService: mockService,
	})

	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}

	req := newQueryRequest([]backend.DataQuery{
		{
			RefID:     "LOG",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "app.logs", DataScopeName: "ds1", ChannelDataType: "log"}),
			TimeRange: timeRange,
		},
		{
			RefID:     "NUM",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.2", Channel: "temperature", DataScopeName: "ds1", ChannelDataType: "numeric", Aggregations: []string{"MEAN"}}),
			TimeRange: timeRange,
		},
	})

	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if mockService.batchComputeCalls != 2 {
		t.Errorf("expected 2 batch compute calls for mixed log/numeric, got %d", mockService.batchComputeCalls)
	}

	for i, req := range mockService.batchRequests {
		if len(req.Requests) != 1 {
			t.Errorf("batch call %d: expected 1 request, got %d", i, len(req.Requests))
		}
	}

	if len(resp.Responses) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(resp.Responses))
	}

	logResp, ok := resp.Responses["LOG"]
	if !ok {
		t.Fatal("expected response for LOG refID")
	}
	numResp, ok := resp.Responses["NUM"]
	if !ok {
		t.Fatal("expected response for NUM refID")
	}

	if logResp.Error != nil {
		t.Errorf("unexpected error for LOG: %v", logResp.Error)
	}
	if numResp.Error != nil {
		t.Errorf("unexpected error for NUM: %v", numResp.Error)
	}
	if len(logResp.Frames) == 0 {
		t.Error("expected frames for LOG response")
	}
	if len(numResp.Frames) == 0 {
		t.Error("expected frames for NUM response")
	}
}

// Distinguishable from the "unknown" fallback a missing identity would produce.
const batchRequestPluginVersion = "9.9.9-test"

func newBatchQueryRequest(queryCount int) *backend.QueryDataRequest {
	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}
	req := newQueryRequest(makeBatchableQueries(queryCount, timeRange))
	req.PluginContext.PluginVersion = batchRequestPluginVersion
	return req
}

func TestBatchQueryPanicKeepsFinishedChunks(t *testing.T) {
	mockService := &mockComputeService{
		batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
			if len(req.Requests) == 1 {
				panic("batch exploded")
			}
			return answerBySize(req)
		},
	}
	ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})

	req := newBatchQueryRequest(maxBatchComputeSubrequests + 1)
	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for i, q := range req.Queries {
		e := resp.Responses[q.RefID].Error
		if i < maxBatchComputeSubrequests {
			if e != nil {
				t.Fatalf("query %s in the finished chunk got error %v, want its result", q.RefID, e)
			}
		} else if e == nil || !strings.Contains(e.Error(), "Batch query failed unexpectedly") {
			t.Errorf("query %s in the panicking chunk got %v, want the panic error", q.RefID, e)
		}
	}
}

func TestBatchComputeStampsSharedRequestID(t *testing.T) {
	mockService := &mockComputeService{
		batchComputeResponse: makeBatchComputeWithUnitsResponse(3),
	}
	ds := withCatalog(&Datasource{computeService: mockService})
	defer ds.Dispose()

	req := newBatchQueryRequest(3)

	if _, err := ds.QueryData(context.Background(), req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	reqs := mockService.lastBatchRequest.Requests
	if len(reqs) != 3 {
		t.Fatalf("expected 3 subrequests, got %d", len(reqs))
	}
	first := reqs[0].RequestId
	if first == nil {
		t.Fatal("expected RequestId to be stamped on subrequests")
	}
	for i, r := range reqs {
		if r.RequestId == nil || *r.RequestId != *first {
			t.Fatalf("subrequest %d does not share the batch RequestId", i)
		}
	}
}

func TestBatchQueryKillPolicy(t *testing.T) {
	tests := []struct {
		name            string
		err             error
		cancelMidFlight bool
		wantKill        bool
	}{
		{
			name:     "transport error",
			err:      fmt.Errorf("connection reset"),
			wantKill: true,
		},
		{
			name:     "confirmed success",
			wantKill: false,
		},
		{
			name:     "error with HTTP status",
			err:      &apiError{Status: http.StatusInternalServerError},
			wantKill: false,
		},
		{
			name:            "context canceled with HTTP status error",
			err:             &apiError{Status: http.StatusBadRequest},
			cancelMidFlight: true,
			wantKill:        true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			mockService := &mockComputeService{
				batchComputeFunc: func(request computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
					if tt.cancelMidFlight {
						cancel()
					}
					if tt.err != nil {
						return computeapi.BatchComputeWithUnitsResponse{}, tt.err
					}
					return makeBatchComputeWithUnitsResponse(len(request.Requests)), nil
				},
			}
			ds := withCatalog(&Datasource{computeService: mockService})

			if _, err := ds.QueryData(ctx, newBatchQueryRequest(1)); err != nil && !errors.Is(err, context.Canceled) {
				t.Fatalf("unexpected error: %v", err)
			}

			if tt.wantKill {
				waitForCondition(t, 2*time.Second, func() bool { return len(mockService.killCallsSnapshot()) >= 1 })
			}
			ds.Dispose()

			if !tt.wantKill {
				// The final flush is async, so a spurious kill needs time to
				// land before a no-kill assertion means anything.
				time.Sleep(3 * killFlushInterval)
				if kills := mockService.killCallsSnapshot(); len(kills) != 0 {
					t.Fatalf("expected no kill, got %v", kills)
				}
				return
			}

			kills := mockService.killCallsSnapshot()
			stamped := mockService.lastBatchRequest.Requests[0].RequestId
			if stamped == nil {
				t.Fatal("expected RequestId to be stamped on the batch")
			}
			if len(kills) != 1 || !slices.Equal(kills[0].ids, []uuid.UUID{*stamped}) {
				t.Fatalf("expected one kill for stamped RequestId %v, got %v", *stamped, kills)
			}
			// The kill is dispatched off the request goroutine, so identity has to
			// ride the enqueue rather than be read from the ambient context later.
			if got := kills[0].ua.PluginVersion; got != batchRequestPluginVersion {
				t.Errorf("kill carried PluginVersion %q, want %q", got, batchRequestPluginVersion)
			}
		})
	}
}

func TestBatchQueryStopsChunkingAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	mockService := &mockComputeService{}
	mockService.batchComputeFunc = func(requestArg computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
		cancel() // cancelled mid-flight during the first chunk
		return makeBatchComputeWithUnitsResponse(len(requestArg.Requests)), nil
	}
	ds := withCatalog(&Datasource{computeService: mockService})

	if _, err := ds.QueryData(ctx, newBatchQueryRequest(4*maxBatchComputeSubrequests)); !errors.Is(err, context.Canceled) {
		t.Fatalf("QueryData error = %v, want context.Canceled", err)
	}

	// The chunk running next to the first may have started before the cancel; no later chunk runs.
	mockService.mu.Lock()
	calls := mockService.batchComputeCalls
	mockService.mu.Unlock()
	if calls < 1 || calls > maxComputeCallsInFlight {
		t.Fatalf("expected chunking to stop after cancellation, got %d batch calls", calls)
	}

	// Only the requestIDs of chunks that were sent get a kill; the never-sent
	// chunks must not enqueue phantom ids.
	killed := func() int {
		total := 0
		for _, kc := range mockService.killCallsSnapshot() {
			total += len(kc.ids)
		}
		return total
	}
	waitForCondition(t, 2*time.Second, func() bool { return killed() >= calls })
	time.Sleep(3 * killFlushInterval)
	if total := killed(); total != calls {
		t.Fatalf("expected %d killed requestIDs, got %d", calls, total)
	}
}

func TestPanicInOneResultTransformAffectsOnlyItsQuery(t *testing.T) {
	realDecode := decodeArrowBucketedNumeric
	decodeArrowBucketedNumeric = func(computeapi.ArrowPlot, []aggColumnSpec, int) ([]seriesGroup, int, error) {
		panic("arrow decode exploded")
	}
	t.Cleanup(func() { decodeArrowBucketedNumeric = realDecode })

	arrow := createTestArrowBucketedNumeric(
		[]int64{1773975408000000000, 1773975414000000000},
		[]float64{0.71, -0.40}, nil)
	mock := &mockComputeService{
		batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
			Results: []computeapi.ComputeWithUnitsResult{
				{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(
					computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(
						computeapi.ArrowPlot{ArrowBinary: arrow}),
				)},
				createMockEnumComputeResult("on"),
			},
		},
	}
	prepared := []preparedQuery{
		{
			Query: backend.DataQuery{RefID: "panics"},
			Model: NominalQueryModel{Channel: "chan-panics", ChannelDataType: ChannelDataTypeNumeric, Aggregations: []string{AggMean}},
		},
		{
			Query: backend.DataQuery{RefID: "healthy"},
			Model: NominalQueryModel{Channel: "chan-healthy", ChannelDataType: ChannelDataTypeString},
		},
	}
	e := newTestQueryExecution(withCatalog(&Datasource{computeService: mock}), nil)

	results := e.executePreparedBatches(context.Background(), prepared)

	panicResp, ok := results["panics"]
	if !ok || panicResp.Error == nil {
		t.Fatalf("expected an error response for the panicking query, got %+v", panicResp)
	}
	if got := panicResp.Error.Error(); got != "Internal error while processing query result" {
		t.Fatalf("expected the per-result panic containment message, got: %q", got)
	}
	healthyResp, ok := results["healthy"]
	if !ok {
		t.Fatal("missing response for the healthy query")
	}
	if healthyResp.Error != nil {
		t.Fatalf("healthy query must not be poisoned by its panicking sibling, got error: %v", healthyResp.Error)
	}
	if len(healthyResp.Frames) != 1 {
		t.Fatalf("healthy query should render one frame, got %d", len(healthyResp.Frames))
	}
}

func TestBatchQueryOmitsMissingNumericBuckets(t *testing.T) {
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	timeRange := backend.TimeRange{From: from, To: from.Add(time.Minute)}
	timestamps := []int64{from.Add(time.Second).UnixNano(), from.Add(2 * time.Second).UnixNano(), from.Add(3 * time.Second).UnixNano()}
	mixed := createTestArrowMultiAggWithNullPattern(t, timestamps, map[string][]float64{
		"mean":  {99, 0, math.NaN()},
		"min":   {0, 0, 0},
		"count": {1, 0, 1},
	}, func(row, column int) bool {
		return column == 1 || (column == 0 && row == 1)
	})
	empty := createTestArrowBucketedNumeric(timestamps, []float64{0, 0, 0}, []bool{true, true, true})
	mockService := &mockComputeService{}
	for _, arrow := range [][]byte{mixed, empty} {
		result := computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: arrow})
		mockService.batchComputeResponse.Results = append(mockService.batchComputeResponse.Results,
			computeapi.ComputeWithUnitsResult{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(result)})
	}
	ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})
	qm := NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp", DataScopeName: "ds1", ChannelDataType: ChannelDataTypeNumeric}
	qm.Aggregations = []string{AggMean, AggMin, AggCount}
	mixedQuery := backend.DataQuery{RefID: "A", JSON: mustMarshal(qm), TimeRange: timeRange, MaxDataPoints: 10000}
	qm.Aggregations = []string{AggMean}
	emptyQuery := backend.DataQuery{RefID: "B", JSON: mustMarshal(qm), TimeRange: timeRange, MaxDataPoints: 10000}
	resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{mixedQuery, emptyQuery}))
	if err != nil {
		t.Fatal(err)
	}

	a := resp.Responses["A"]
	if a.Error != nil || len(a.Frames) != 2 {
		t.Fatalf("A: got %d frames and error %v, want mean and count frames", len(a.Frames), a.Error)
	}
	mean, count := a.Frames[0], a.Frames[1]
	if mean.Name != "temp (mean)" || mean.Rows() != 2 {
		t.Fatalf("mean: got %q with %d rows, want two non-null rows", mean.Name, mean.Rows())
	}
	wire, err := mean.MarshalArrow()
	if err != nil {
		t.Fatal(err)
	}
	mean, err = data.UnmarshalArrowFrame(wire)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []int64{timestamps[0], timestamps[2]} {
		if got := mean.Fields[0].At(i).(time.Time).UnixNano(); got != want {
			t.Errorf("mean timestamp %d = %d, want %d", i, got, want)
		}
	}
	if mean.Fields[1].Type() != data.FieldTypeNullableFloat64 {
		t.Errorf("mean value type = %s, want nullable float64 for a series with NaN", mean.Fields[1].Type())
	}
	if count.Fields[1].Type() != data.FieldTypeFloat64 {
		t.Errorf("count value type = %s, want float64 once missing buckets are dropped", count.Fields[1].Type())
	}
	if got := mean.Fields[1].At(0).(*float64); got == nil || *got != 99 {
		t.Errorf("mean first value = %v, want 99", got)
	}
	if got := mean.Fields[1].At(1).(*float64); got == nil || !math.IsNaN(*got) {
		t.Errorf("mean last value = %v, want a non-null NaN", got)
	}
	if count.Name != "temp (count)" || count.Rows() != 3 {
		t.Fatalf("count: got %q with %d rows, want all three rows", count.Name, count.Rows())
	}
	if got := count.Fields[1].At(1).(float64); got != 0 {
		t.Errorf("count middle value = %v, want zero", got)
	}
	if got := count.Fields[0].At(1).(time.Time).UnixNano(); got != timestamps[1] {
		t.Errorf("count middle timestamp = %d, want %d", got, timestamps[1])
	}

	b := resp.Responses["B"]
	if b.Error != nil || len(b.Frames) != 0 {
		t.Fatalf("B: want no frames, got %+v", b)
	}
}

func TestBatchQueryCapsBucketTimesAtRangeEnd(t *testing.T) {
	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}
	inRange, pastEnd := timeRange.To.Add(-time.Minute), timeRange.To.Add(30*time.Second)
	numericBytes := createTestArrowBucketedNumeric([]int64{inRange.UnixNano(), pastEnd.UnixNano()}, []float64{1, 2}, nil)
	enumBytes := createTestArrowBucketedEnum([]enumRow{
		{ts: inRange.UnixNano(), hist: []enumCount{{"on", 1}}},
		{ts: pastEnd.UnixNano(), hist: []enumCount{{"off", 1}}},
	})
	tests := []struct {
		name            string
		channelDataType string
		response        computeapi.ComputeNodeResponse
	}{
		{"numeric", ChannelDataTypeNumeric, computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: numericBytes})},
		{"enum", ChannelDataTypeString, computeapi.NewComputeNodeResponseFromArrowBucketedEnum(computeapi.ArrowPlot{ArrowBinary: enumBytes})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockService := &mockComputeService{batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
				Results: []computeapi.ComputeWithUnitsResult{{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(tt.response)}},
			}}
			ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})
			qm := NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp", DataScopeName: "ds1", ChannelDataType: tt.channelDataType}
			query := backend.DataQuery{RefID: "A", JSON: mustMarshal(qm), TimeRange: timeRange, MaxDataPoints: 100}

			resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{query}))
			if err != nil {
				t.Fatal(err)
			}
			frames := resp.Responses["A"].Frames
			if len(frames) != 1 {
				t.Fatalf("frames = %d, want 1 (error %v)", len(frames), resp.Responses["A"].Error)
			}
			times := frames[0].Fields[0]
			if got := []time.Time{times.At(0).(time.Time), times.At(1).(time.Time)}; !got[0].Equal(inRange) || !got[1].Equal(timeRange.To) {
				t.Errorf("times = %v, want [%v %v]", got, inRange, timeRange.To)
			}
		})
	}
}

func TestBatchQueryDropsFirstLastSamplesOutsideRange(t *testing.T) {
	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}
	at := func(d time.Duration) int64 { return timeRange.From.Add(d).UnixNano() }
	// The first bucket starts before the range and the last ends after it.
	arrowBytes := createTestArrowFirstLast(t,
		[]int64{at(20 * time.Minute), at(40 * time.Minute), at(60 * time.Minute)},
		[]float64{10, 20, 30}, []int64{at(-time.Second), at(30 * time.Minute), at(59 * time.Minute)},
		[]float64{15, 25, 35}, []int64{at(time.Minute), at(31 * time.Minute), at(time.Hour + time.Second)},
	)
	mockService := &mockComputeService{batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(
			computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: arrowBytes}))}},
	}}
	ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})
	qm := NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp", DataScopeName: "ds1", ChannelDataType: ChannelDataTypeNumeric, Aggregations: []string{AggFirstPoint, AggLastPoint}}
	query := backend.DataQuery{RefID: "A", JSON: mustMarshal(qm), TimeRange: timeRange, MaxDataPoints: 3}

	resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{query}))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]int64{
		"temp (first)": {at(30 * time.Minute), at(59 * time.Minute)},
		"temp (last)":  {at(time.Minute), at(31 * time.Minute)},
	}
	frames := resp.Responses["A"].Frames
	if len(frames) != len(want) {
		t.Fatalf("frames = %d, want %d", len(frames), len(want))
	}
	for _, frame := range frames {
		times := frame.Fields[0]
		got := make([]int64, times.Len())
		for i := range got {
			got[i] = times.At(i).(time.Time).UnixNano()
		}
		if !slices.Equal(got, want[frame.Name]) {
			t.Errorf("%s times = %v, want %v", frame.Name, got, want[frame.Name])
		}
	}
}

// computeLogStore serves log lines like the compute service: the lines in the request's range,
// ordered by time and id, ascending, up to the page size of them after the page token, or before it
// for a negative page size. With no token a page starts from the end of the range it pages from.
// With inclusive set a page also returns the token's line, as the service's in-memory pager does.
// Lines are nanoseconds after 01:00:00 on 2024-01-01, a line's index is its id, and its time is its
// message, so lines that share a time differ only by id.
func computeLogStore(t *testing.T, nanos []int, inclusive bool) *mockComputeService {
	base := time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)
	at := func(ts api.Timestamp) int { return int(time.Unix(int64(ts.Seconds), int64(ts.Nanos)).Sub(base)) }
	compare := func(i int, key [2]int) int { return cmp.Or(cmp.Compare(nanos[i], key[0]), cmp.Compare(i, key[1])) }
	sorted := make([]int, len(nanos))
	for i := range sorted {
		sorted[i] = i
	}
	slices.SortFunc(sorted, func(a, b int) int { return compare(a, [2]int{nanos[b], b}) })
	return &mockComputeService{batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
		page, _ := summarizationPageInfo(t, *summarizeSeriesFromNode(t, req.Requests[0].Node).SummarizationStrategy)
		from, to := at(req.Requests[0].Start), at(req.Requests[0].End)
		var lines []int
		for _, i := range sorted {
			if from <= nanos[i] && nanos[i] <= to {
				lines = append(lines, i)
			}
		}
		before, after := lines, lines
		if page.PageToken != nil {
			_ = page.PageToken.AcceptFuncs(func(token computeapi.TimestampAndId) error {
				p, found := slices.BinarySearchFunc(lines, [2]int{at(token.Timestamp), int(token.Id[0]) | int(token.Id[1])<<8}, compare)
				q := p
				if found {
					q++
				}
				if inclusive {
					p, q = q, p
				}
				before, after = lines[:p], lines[q:]
				return nil
			}, func(string) error { return nil })
		}
		if page.PageSize < 0 {
			lines = before[max(0, len(before)+page.PageSize):]
		} else {
			lines = after[:min(page.PageSize, len(after))]
		}
		paged := computeapi.PagedLogPlot{}
		for _, i := range lines {
			paged.Timestamps = append(paged.Timestamps, timestampFromTime(base.Add(time.Duration(nanos[i]))))
			paged.Values = append(paged.Values, computeapi.LogValue{Message: strconv.Itoa(nanos[i]), Id: [16]byte{byte(i), byte(i >> 8)}})
		}
		result := computeapi.NewComputeNodeResultFromSuccess(computeapi.NewComputeNodeResponseFromPagedLog(paged))
		return computeapi.BatchComputeWithUnitsResponse{Results: []computeapi.ComputeWithUnitsResult{{ComputeResult: result}}}, nil
	}}
}

func TestComputeLogScrollPageContinuesFromItsLine(t *testing.T) {
	// More lines than a page share one nanosecond in millisecond .123; two older lines follow.
	const ms123, ms122 = 123_000_000, 122_000_000
	nanos := []int{ms122 + 1, ms122 + 2}
	for range 50 + logPageSize {
		nanos = append(nanos, ms123+1)
	}
	at := func(ns int) time.Time { return time.Date(2024, 1, 1, 1, 0, 0, ns, time.UTC) }
	for _, inclusive := range []bool{false, true} {
		for _, newestFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("service repeats the cursor line: %v, newest first: %v", inclusive, newestFirst), func(t *testing.T) {
				service := computeLogStore(t, nanos, inclusive)
				ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: service})
				query := func(model NominalQueryModel, from, to time.Time) *data.Frame {
					resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{{
						RefID:     "A",
						JSON:      mustMarshal(model),
						TimeRange: backend.TimeRange{From: from, To: to},
					}}))
					if err != nil || resp.Responses["A"].Error != nil || len(resp.Responses["A"].Frames) != 1 || resp.Responses["A"].Frames[0].Rows() == 0 {
						t.Fatalf("QueryData() = %v, %v; want one frame with lines", err, resp.Responses["A"])
					}
					return resp.Responses["A"].Frames[0]
				}
				model := NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "app.logs", DataScopeName: "ds1", ChannelDataType: ChannelDataTypeLog}
				// Grafana asks for older lines with a range ending at the oldest line's millisecond, and for
				// newer lines, on oldest-first panels, with one starting at the newest line's.
				older := func(frame *data.Frame) *data.Frame {
					last := frame.Rows() - 1
					oldest := frame.Fields[0].At(last).(time.Time)
					m := model
					m.ScrollID = frame.Fields[2].At(last).(string)
					return query(m, at(0), oldest.Truncate(time.Millisecond))
				}
				newer := func(frame *data.Frame) *data.Frame {
					newest := frame.Fields[0].At(0).(time.Time)
					m := model
					m.ScrollID, m.ScrollNewer = frame.Fields[2].At(0).(string), true
					return query(m, newest.Truncate(time.Millisecond), at(999_000_000))
				}
				var pages []*data.Frame
				if newestFirst {
					first := query(model, at(0), at(ms123))
					pages = []*data.Frame{first, older(first)}
				} else {
					first := query(model, at(0), at(ms122))
					second := newer(first)
					pages = []*data.Frame{first, second, newer(second)}
				}

				seen := map[string]bool{}
				for _, frame := range pages {
					for i := range frame.Rows() {
						seen[frame.Fields[2].At(i).(string)] = true
					}
				}
				if len(service.batchRequests) != len(pages) || len(seen) != len(nanos) {
					t.Errorf("calls, distinct lines = %d, %d; want %d, %d", len(service.batchRequests), len(seen), len(pages), len(nanos))
				}
			})
		}
	}
}

func TestQueryDataFiltersToRangeOnlyForAlerts(t *testing.T) {
	timeRange := backend.TimeRange{
		From: time.Date(2024, 1, 1, 0, 0, 3, 500_000_000, time.UTC),
		To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	}
	for _, fromAlert := range []bool{false, true} {
		t.Run(fmt.Sprintf("fromAlert=%v", fromAlert), func(t *testing.T) {
			mockService := &mockComputeService{batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
				Results: []computeapi.ComputeWithUnitsResult{{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(
					computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: createTestArrowBucketedNumeric(nil, nil, nil)}))}},
			}}
			ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})
			qm := NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp", DataScopeName: "ds1", ChannelDataType: ChannelDataTypeNumeric}
			req := newQueryRequest([]backend.DataQuery{{RefID: "A", JSON: mustMarshal(qm), TimeRange: timeRange, MaxDataPoints: 100}})
			if fromAlert {
				req.Headers = map[string]string{backend.FromAlertHeaderName: "true"}
			}

			if _, err := ds.QueryData(context.Background(), req); err != nil {
				t.Fatal(err)
			}
			// Dashboards filter only the end, to keep a sample at the request end out.
			if got := strings.Contains(string(mustMarshal(mockService.lastBatchRequest)), `"startTime"`); got != fromAlert {
				t.Errorf("request filters from the range start: %v, want %v", got, fromAlert)
			}
		})
	}
}

func TestLogQueriesLeaveOutAdHocFiltersWithoutTheirArg(t *testing.T) {
	const vehicleNotice = "Ad hoc filter vehicle = a is not applied here: no log line in the time range has the arg vehicle."
	tests := []struct {
		name        string
		query       NominalQueryModel
		wantBatches []int // subrequests in each batch call
		wantRows    int
		wantNotice  string
		wantMissing []string
	}{
		{"an ad hoc arg no line has", NominalQueryModel{AdHocFilters: []TagFilter{row("host", "=", "h1"), row("vehicle", "=", "a")}},
			[]int{3, 1}, 2, vehicleNotice, []string{"vehicle"}},
		{"an ad hoc regex on an arg no line has", NominalQueryModel{AdHocFilters: []TagFilter{row("vehicle", "=~", "a.*")}},
			[]int{2, 1}, 2, "Ad hoc filter vehicle =~ a.* is not applied here: no log line in the time range has the arg vehicle.", []string{"vehicle"}},
		{"ad hoc filters on args the lines have", NominalQueryModel{AdHocFilters: []TagFilter{row("host", "=", "h1")}},
			[]int{2}, 2, "", nil},
		{"an ad hoc != on an arg no line has", NominalQueryModel{AdHocFilters: []TagFilter{row("vehicle", "!=", "a")}},
			[]int{1}, 0, "", nil},
		{"a query row on an arg no line has", NominalQueryModel{TagFilters: []TagFilter{row("vehicle", "=", "a")}},
			[]int{1}, 0, "", nil},
		{"a scroll page leaves out the args its session found missing", NominalQueryModel{ScrollPage: true, SkipAdHocArgs: []string{"vehicle"},
			AdHocFilters: []TagFilter{row("host", "=", "h1"), row("vehicle", "=", "a")}}, []int{1}, 2, "", nil},
		{"a scroll page does not check args", NominalQueryModel{ScrollPage: true, AdHocFilters: []TagFilter{row("vehicle", "=", "a")}},
			[]int{1}, 0, "", nil},
		{"a first page with a remembered missing arg runs once", NominalQueryModel{SkipAdHocArgs: []string{"vehicle"},
			AdHocFilters: []TagFilter{row("host", "=", "h1"), row("vehicle", "=", "a")}}, []int{3}, 2, vehicleNotice, []string{"vehicle"}},
		{"a remembered arg that lines now have runs again with its filter", NominalQueryModel{SkipAdHocArgs: []string{"host"},
			AdHocFilters: []TagFilter{row("host", "=", "h1")}}, []int{2, 1}, 2, "", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := argCheckService("vehicle")
			ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mock})
			qm := tt.query
			qm.DatasetRid, qm.Channel, qm.ChannelDataType = "ri.catalog.main.dataset.abc", "logs", ChannelDataTypeLog
			timeRange := backend.TimeRange{From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)}
			resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{{RefID: "A", JSON: mustMarshal(qm), TimeRange: timeRange}}))
			if err != nil {
				t.Fatal(err)
			}
			r := resp.Responses["A"]
			if r.Error != nil || len(r.Frames) != 1 {
				t.Fatalf("response = %+v", r)
			}
			if batches := batchSizes(mock); !slices.Equal(batches, tt.wantBatches) || r.Frames[0].Rows() != tt.wantRows {
				t.Errorf("batches = %v, rows = %d; want %v, %d", batches, r.Frames[0].Rows(), tt.wantBatches, tt.wantRows)
			}
			notices, missing := leftOutArgs(r.Frames[0])
			if tt.wantNotice != "" && !slices.Contains(notices, tt.wantNotice) {
				t.Errorf("notices = %q, want %q", notices, tt.wantNotice)
			}
			if !slices.Equal(missing, tt.wantMissing) {
				t.Errorf("missing args = %v, want %v", missing, tt.wantMissing)
			}
			last := string(mustMarshal(mock.batchRequests[len(mock.batchRequests)-1].Requests[0]))
			for _, f := range qm.AdHocFilters {
				if f.Key == "host" && !strings.Contains(last, `"literal":"host"`) {
					t.Errorf("the page lost the host filter: %s", last)
				}
			}
			if tt.wantMissing != nil || tt.query.SkipAdHocArgs != nil {
				if strings.Contains(last, `"literal":"vehicle"`) {
					t.Errorf("the page still filters by vehicle: %s", last)
				}
			}
		})
	}
}

// Ad hoc filters reach every panel, so a row the panel's channel type cannot use is left out with a
// notice, while the same row in the query itself is an error.
func TestAdHocFiltersTheChannelCannotUseAreLeftOut(t *testing.T) {
	tests := []struct {
		name         string
		query        NominalQueryModel
		wantNotice   string
		wantSeverity data.NoticeSeverity
		wantErr      string
	}{
		{"an ad hoc regex on a numeric query", NominalQueryModel{ChannelDataType: ChannelDataTypeNumeric, AdHocFilters: []TagFilter{row("level", "=~", "err")}},
			"Ad hoc filter `level =~ err` is not applied. Tag filter `level` uses `=~`, which only log queries support.", data.NoticeSeverityInfo, ""},
		{"an ad hoc comparison on a log query", NominalQueryModel{ChannelDataType: ChannelDataTypeLog, AdHocFilters: []TagFilter{row("level", ">", "1")}},
			"Ad hoc filter `level > 1` is not applied. Tag filter `level` uses `>`, which is not supported.", data.NoticeSeverityWarning, ""},
		{"an ad hoc regex that does not compile on a log query", NominalQueryModel{ChannelDataType: ChannelDataTypeLog, AdHocFilters: []TagFilter{row("level", "=~", "(")}},
			"Ad hoc filter `level =~ (` is not applied. Tag filter `level` regex does not compile: error parsing regexp: missing closing ): `(`.", data.NoticeSeverityWarning, ""},
		{"a log scroll page repeats no notice", NominalQueryModel{ChannelDataType: ChannelDataTypeLog, ScrollPage: true, AdHocFilters: []TagFilter{row("level", ">", "1")}},
			"", 0, ""},
		{"a query's own regex on a numeric query", NominalQueryModel{ChannelDataType: ChannelDataTypeNumeric, TagFilters: []TagFilter{row("level", "=~", "err")}},
			"", 0, "Tag filter `level` uses `=~`, which only log queries support."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := argCheckService()
			if tt.query.ChannelDataType != ChannelDataTypeLog {
				mock = &mockComputeService{batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
					return makeBatchComputeWithUnitsResponse(len(req.Requests)), nil
				}}
			}
			ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mock})
			qm := tt.query
			qm.DatasetRid, qm.Channel = "ri.catalog.main.dataset.abc", "speed"
			timeRange := backend.TimeRange{From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)}
			resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{{RefID: "A", JSON: mustMarshal(qm), TimeRange: timeRange, MaxDataPoints: 100}}))
			if err != nil {
				t.Fatal(err)
			}
			r := resp.Responses["A"]
			if tt.wantErr != "" {
				if r.Error == nil || !strings.Contains(r.Error.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want containing %q", r.Error, tt.wantErr)
				}
				return
			}
			if r.Error != nil || len(r.Frames) == 0 {
				t.Fatalf("response = %+v", r)
			}
			var want []data.Notice
			if tt.wantNotice != "" {
				want = []data.Notice{{Severity: tt.wantSeverity, Text: tt.wantNotice}}
			}
			var got []data.Notice
			if r.Frames[0].Meta != nil {
				got = r.Frames[0].Meta.Notices
			}
			if !slices.Equal(got, want) {
				t.Errorf("notices = %+v, want %+v", got, want)
			}
			if len(mock.batchRequests) != 1 || strings.Contains(string(mustMarshal(mock.batchRequests[0])), `"literal":"level"`) {
				t.Errorf("want one request without the level filter, got %d: %s", len(mock.batchRequests), mustMarshal(mock.batchRequests))
			}
		})
	}
}

// Two log queries share a batch, and the second one's RefID looks like the first one's probes. Each
// query must get its own page, notices and missing args.
func TestLogQueriesInOneBatchKeepTheirOwnArgChecks(t *testing.T) {
	mock := argCheckService("vehicle", "rack")
	ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mock})
	timeRange := backend.TimeRange{From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)}
	query := func(refID string, filters ...TagFilter) backend.DataQuery {
		qm := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.abc", Channel: "logs", ChannelDataType: ChannelDataTypeLog, AdHocFilters: filters}
		return backend.DataQuery{RefID: refID, JSON: mustMarshal(qm), TimeRange: timeRange}
	}
	resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{
		query("A", row("vehicle", "=", "a"), row("rack", "=~", "r.*")),
		query("A/0", row("host", "=", "h1")),
	}))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		refID       string
		wantNotices []string
		wantMissing []string
	}{
		{"A", []string{"Ad hoc filters vehicle = a; rack =~ r.* are not applied here: no log line in the time range has the args vehicle, rack."}, []string{"vehicle", "rack"}},
		{"A/0", nil, nil},
	} {
		r := resp.Responses[tc.refID]
		if r.Error != nil || len(r.Frames) != 1 || r.Frames[0].Rows() != 2 {
			t.Fatalf("%s: response = %+v", tc.refID, r)
		}
		if notices, missing := leftOutArgs(r.Frames[0]); !slices.Equal(notices, tc.wantNotices) || !slices.Equal(missing, tc.wantMissing) {
			t.Errorf("%s: notices %q and missing %v, want %q and %v", tc.refID, notices, missing, tc.wantNotices, tc.wantMissing)
		}
	}
	// Two pages and three arg checks, then A again without the filters whose args no line has.
	if batches, want := batchSizes(mock), []int{5, 1}; !slices.Equal(batches, want) {
		t.Errorf("batches = %v, want %v", batches, want)
	}
}

func TestQueryDataNullabilityFollowsGrafanaRequest(t *testing.T) {
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	timestamps := []int64{from.Add(time.Second).UnixNano(), from.Add(2 * time.Second).UnixNano()}
	result := computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: createTestArrowBucketedNumeric(timestamps, []float64{1, 2}, nil)})
	mockService := &mockComputeService{}
	mockService.batchComputeResponse.Results = []computeapi.ComputeWithUnitsResult{{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(result)}}
	ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})
	qm := NominalQueryModel{AssetRid: "ri.nominal.main.asset.1", Channel: "temp", DataScopeName: "ds1", ChannelDataType: ChannelDataTypeNumeric}
	query := backend.DataQuery{RefID: "A", JSON: mustMarshal(qm), TimeRange: backend.TimeRange{From: from, To: from.Add(time.Minute)}, MaxDataPoints: 10000}

	for _, tc := range []struct {
		name         string
		version      string
		fromAlert    bool
		fromExpr     bool
		wantNullable bool
	}{
		{"dashboard", "12.4.15", false, false, false},
		{"alerting", "12.4.15", true, false, true},
		{"expression", "12.4.15", false, true, true},
		{"expression on a 13.4 build", "13.4.0-43210257101", false, true, true},
		{"alerting on 13.4", "13.4.0", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := newQueryRequest([]backend.DataQuery{query})
			ua, err := useragent.New(tc.version, "linux", "amd64")
			if err != nil {
				t.Fatal(err)
			}
			req.PluginContext.UserAgent = ua
			req.Headers = map[string]string{}
			if tc.fromAlert {
				req.Headers[backend.FromAlertHeaderName] = "true"
			}
			if tc.fromExpr {
				req.SetHTTPHeader(fromExpressionHeader, "true")
			}
			resp, err := ds.QueryData(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			a := resp.Responses["A"]
			if a.Error != nil || len(a.Frames) != 1 {
				t.Fatalf("got %d frames and error %v, want 1 frame", len(a.Frames), a.Error)
			}
			if got := a.Frames[0].Fields[1].Nullable(); got != tc.wantNullable {
				t.Errorf("value field nullable = %v, want %v", got, tc.wantNullable)
			}
		})
	}
}

// An array channel query without an index reads element 0 and says so, however its type was found.
func TestQueryDataNotesTheDefaultArrayIndex(t *testing.T) {
	want := "Channel `joints` is an array channel; reading element 0. Set an index to read another."
	for _, tt := range []struct {
		name, index string
		want        []string
	}{
		{"no index", "", []string{want}},
		{"index 0", "0", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mockService := &mockComputeService{}
			mockService.batchComputeResponse.Results = []computeapi.ComputeWithUnitsResult{createMockArrowComputeResult([]float64{1})}
			ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mockService})
			qm := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "joints", ChannelDataType: ChannelDataTypeDoubleArray, ArrayIndex: tt.index}
			resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{{RefID: "A", JSON: mustMarshal(qm)}}))
			if err != nil {
				t.Fatal(err)
			}
			a := resp.Responses["A"]
			if a.Error != nil || len(a.Frames) != 1 {
				t.Fatalf("response = %v, %d frames; want one frame", a.Error, len(a.Frames))
			}
			var got []string
			if a.Frames[0].Meta != nil {
				for _, n := range a.Frames[0].Meta.Notices {
					got = append(got, n.Text)
				}
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("notices = %q, want %q", got, tt.want)
			}
		})
	}
}
