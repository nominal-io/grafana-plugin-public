package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	sdklog "github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	tagapi "github.com/nominal-io/nominal-api-go/scout/tag/api"
)

const splitTestDataset = "ri.catalog.main.dataset.split"

// splitTags is a tag service whose channel has counts[key] distinct values of each key, served
// tagSearchPageSize to a page, and the tag sets sets. A non-nil err fails every call.
func splitTags(counts map[string]int, sets []map[string]string, err error) *fakeTagSearchService {
	return &fakeTagSearchService{
		values: func(req tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error) {
			if err != nil {
				return tagapi.BatchGetAvailableTagValuesResponse{}, err
			}
			resp := tagapi.BatchGetAvailableTagValuesResponse{Results: map[string][]api.TagValue{}, NextPageTokens: map[string]api.TagValue{}}
			n := counts[string(req.TagName)]
			for id := range req.Requests {
				start, _ := strconv.Atoi(string(req.PageTokens[id]))
				end := min(start+tagSearchPageSize, n)
				for i := start; i < end; i++ {
					resp.Results[id] = append(resp.Results[id], api.TagValue(fmt.Sprintf("v%d", i)))
				}
				if end < n {
					resp.NextPageTokens[id] = api.TagValue(strconv.Itoa(end))
				}
			}
			return resp, nil
		},
		fullTags: func(tagapi.GetFullTagsForChannelRequest) (tagapi.GetFullTagsForChannelResponse, error) {
			resp := tagapi.GetFullTagsForChannelResponse{}
			for _, set := range sets {
				tags := map[api.TagName]api.TagValue{}
				for k, v := range set {
					tags[api.TagName(k)] = api.TagValue(v)
				}
				resp.Results = append(resp.Results, tagapi.TagsWithValues{Tags: tags})
			}
			return resp, err
		},
	}
}

// tagSets returns n tag sets with distinct values of keys, plus missing sets that lack the last key.
func tagSets(n, missing int, keys ...string) []map[string]string {
	var sets []map[string]string
	for i := range n + missing {
		set := map[string]string{"other": "x"}
		for j, key := range keys {
			if i < n || j < len(keys)-1 {
				set[key] = fmt.Sprintf("%s%d", key, i)
			}
		}
		sets = append(sets, set)
	}
	return sets
}

var splitTestRange = backend.TimeRange{From: time.Unix(0, 0), To: time.Unix(3600, 0)}

// splitQuery is a numeric query on the test dataset split by keys, for maxDataPoints points.
func splitQuery(refID string, aggs []string, maxDataPoints int64, keys ...string) backend.DataQuery {
	return backend.DataQuery{
		RefID:         refID,
		MaxDataPoints: maxDataPoints,
		TimeRange:     splitTestRange,
		JSON: mustMarshal(NominalQueryModel{DatasetRid: splitTestDataset, Channel: "speed", ChannelDataType: ChannelDataTypeNumeric,
			Aggregations: aggs, SplitByTags: keys}),
	}
}

func splitTestDatasource(tags *fakeTagSearchService, compute *mockComputeService) *Datasource {
	settings := testDatasourceSettings()
	settings.UID = "split-ds"
	return withCatalog(&Datasource{settings: settings, computeService: compute, tagSearchService: tags})
}

func alertRequest(req *backend.QueryDataRequest) *backend.QueryDataRequest {
	req.Headers = map[string]string{backend.FromAlertHeaderName: "true"}
	return req
}

func TestSplitGroupBudget(t *testing.T) {
	tests := []struct {
		name   string
		qm     NominalQueryModel
		points int
		budget int
		want   int
	}{
		{"one aggregation", NominalQueryModel{Aggregations: []string{AggMean}}, 1000, maxDashboardSplitValues, 2000},
		{"aggregations divide", NominalQueryModel{Aggregations: []string{AggMin, AggMean, AggMax}}, 1000, maxDashboardSplitValues, 666},
		{"LTTB points weigh 2", NominalQueryModel{Aggregations: []string{AggLTTB}}, 1000, maxDashboardSplitValues, 1000},
		{"string buckets weigh 8", NominalQueryModel{ChannelDataType: ChannelDataTypeString}, 1000, maxDashboardSplitValues, 250},
		{"alert budget", NominalQueryModel{Aggregations: []string{AggMean}}, 1000, maxAlertSplitValues, 4000},
		{"groups are capped", NominalQueryModel{Aggregations: []string{AggMean}}, 100, maxDashboardSplitValues, maxSplitGroups},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.qm.Points.Count = tt.points
			if got := splitGroupBudget(tt.qm, tt.budget); got != tt.want {
				t.Errorf("splitGroupBudget = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestSplitSizeCheck(t *testing.T) {
	mean, three := []string{AggMean}, []string{AggMin, AggMean, AggMax}
	tests := []struct {
		name      string
		query     backend.DataQuery
		alert     bool
		counts    map[string]int
		sets      []map[string]string
		wantErr   string // a part of the error; none means the query runs
		wantPages int    // tag value calls
		wantSets  int    // tag set calls
	}{
		{name: "dashboard at its budget", query: splitQuery("A", mean, 1000, "unit"), counts: map[string]int{"unit": 2000}, wantPages: 2},
		{name: "dashboard over its budget", query: splitQuery("A", mean, 1000, "unit"), counts: map[string]int{"unit": 2001}, wantPages: 2,
			wantErr: "Split by `unit` has more than 2000 tag values, too many to read at 1000 points each. Add tag filters, or lower Max data points."},
		{name: "pages stop past the budget", query: splitQuery("A", mean, 1000, "unit"), counts: map[string]int{"unit": 9000}, wantPages: 2,
			wantErr: "more than 2000 tag values"},
		{name: "groups capped at 10,000", query: splitQuery("A", mean, 100, "unit"), counts: map[string]int{"unit": 10_001}, wantPages: 10,
			wantErr: "Split by `unit` has more than 10000 tag values, the most one query can split into. Add tag filters."},
		{name: "10,000 groups fit", query: splitQuery("A", mean, 100, "unit"), counts: map[string]int{"unit": 10_000}, wantPages: 10},
		{name: "aggregations count", query: splitQuery("A", three, 1000, "unit"), counts: map[string]int{"unit": 667}, wantPages: 1,
			wantErr: "too many to read at 1000 points each across 3 aggregations. Add tag filters, use fewer aggregations, or lower Max data points."},
		{name: "fewer aggregations fit", query: splitQuery("A", three, 1000, "unit"), counts: map[string]int{"unit": 666}, wantPages: 1},
		{name: "LTTB over its budget", query: splitQuery("A", []string{AggLTTB}, 1000, "unit"), counts: map[string]int{"unit": 1001}, wantPages: 1,
			wantErr: "more than 1000 tag values"},
		{name: "LTTB at its budget", query: splitQuery("A", []string{AggLTTB}, 1000, "unit"), counts: map[string]int{"unit": 1000}, wantPages: 1},
		{name: "alert at its budget", query: splitQuery("A", mean, 1000, "unit"), alert: true, counts: map[string]int{"unit": 4000}, wantPages: 4},
		{name: "alert over its budget", query: splitQuery("A", mean, 1000, "unit"), alert: true, counts: map[string]int{"unit": 4001}, wantPages: 4,
			wantErr: "Add tag filters, or lower Max data points in the rule query's Options."},
		{name: "no values counted", query: splitQuery("A", mean, 1000, "unit"), counts: map[string]int{}, wantPages: 1},
		{name: "keys whose product fits", query: splitQuery("A", mean, 1000, "unit", "site"), counts: map[string]int{"unit": 40, "site": 50}, wantPages: 2},
		{name: "combinations fit where the product does not", query: splitQuery("A", mean, 1000, "unit", "site"),
			counts: map[string]int{"unit": 100, "site": 100}, sets: tagSets(1500, 1000, "unit", "site"), wantPages: 2, wantSets: 1},
		{name: "combinations over the budget", query: splitQuery("A", mean, 1000, "unit", "site"),
			counts: map[string]int{"unit": 100, "site": 100}, sets: tagSets(2001, 0, "unit", "site"), wantPages: 2, wantSets: 1,
			wantErr: "Split by `unit`, `site` has more than 2000 tag combinations"},
		{name: "a key without values", query: splitQuery("A", mean, 1000, "unit", "site"), counts: map[string]int{"unit": 5000}, wantPages: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			compute := &mockComputeService{batchComputeFunc: answerBySize}
			tags := splitTags(tt.counts, tt.sets, nil)
			ds := splitTestDatasource(tags, compute)
			req := newQueryRequest([]backend.DataQuery{tt.query})
			if tt.alert {
				alertRequest(req)
			}
			resp, err := ds.QueryData(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			if len(tags.valRequests) != tt.wantPages || len(tags.setRequests) != tt.wantSets {
				t.Errorf("%d tag value and %d tag set calls, want %d and %d", len(tags.valRequests), len(tags.setRequests), tt.wantPages, tt.wantSets)
			}
			got := resp.Responses["A"]
			if tt.wantErr == "" {
				// The mock's answer fits only MEAN, so other shapes may fail to transform after running.
				if compute.batchComputeCalls != 1 || (got.Error != nil && strings.Contains(got.Error.Error(), "Split by")) {
					t.Fatalf("error %v after %d compute calls, want the query to run", got.Error, compute.batchComputeCalls)
				}
				return
			}
			if got.Error == nil || !strings.Contains(got.Error.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", got.Error, tt.wantErr)
			}
			if got.Status != backend.StatusBadRequest || got.ErrorSource != backend.ErrorSourceDownstream {
				t.Errorf("status %v from %v, want a downstream bad request", got.Status, got.ErrorSource)
			}
			if compute.batchComputeCalls != 0 {
				t.Errorf("%d compute calls, want none for a rejected split", compute.batchComputeCalls)
			}
		})
	}
}

// Tag sets are read for at most splitCombinationPages pages; past that the product of the counts
// stands, and rejects the query.
func TestSplitCombinationPagesAreCapped(t *testing.T) {
	tags := splitTags(map[string]int{"unit": 100, "site": 100}, nil, nil)
	tags.fullTags = func(tagapi.GetFullTagsForChannelRequest) (tagapi.GetFullTagsForChannelResponse, error) {
		// Every page holds tag sets without the split keys and promises another.
		return tagapi.GetFullTagsForChannelResponse{Results: []tagapi.TagsWithValues{{Tags: map[api.TagName]api.TagValue{"other": "x"}}}, NextPageToken: new("next")}, nil
	}
	compute := &mockComputeService{batchComputeFunc: answerBySize}
	ds := splitTestDatasource(tags, compute)
	resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{splitQuery("A", []string{AggMean}, 1000, "unit", "site")}))
	if err != nil {
		t.Fatal(err)
	}
	if len(tags.setRequests) != splitCombinationPages {
		t.Errorf("%d tag set calls, want %d", len(tags.setRequests), splitCombinationPages)
	}
	if got := resp.Responses["A"].Error; got == nil || !strings.Contains(got.Error(), "more than 2000 tag combinations") {
		t.Errorf("error = %v, want the size error", got)
	}
	if compute.batchComputeCalls != 0 {
		t.Errorf("%d compute calls, want none", compute.batchComputeCalls)
	}
}

func TestSplitCountPanicFailsTheQuery(t *testing.T) {
	tags := &fakeTagSearchService{values: func(tagapi.BatchGetAvailableTagValuesRequest) (tagapi.BatchGetAvailableTagValuesResponse, error) {
		panic("tag search exploded")
	}}
	compute := &mockComputeService{batchComputeFunc: answerBySize}
	ds := splitTestDatasource(tags, compute)
	resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{splitQuery("A", []string{AggMean}, 1000, "unit", "site")}))
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.Responses["A"].Error; got == nil || !strings.Contains(got.Error(), "failed unexpectedly") {
		t.Errorf("error = %v, want the recovered panic", got)
	}
	if compute.batchComputeCalls != 0 {
		t.Errorf("%d compute calls, want none", compute.batchComputeCalls)
	}
}

// The count reads the query's scope, with its filters, over the range rounded out to 5 minutes.
func TestSplitCountRequest(t *testing.T) {
	tags := splitTags(map[string]int{"unit": 3}, nil, nil)
	ds := splitTestDatasource(tags, &mockComputeService{batchComputeFunc: answerBySize})
	qm := NominalQueryModel{DatasetRid: splitTestDataset, Channel: "speed", ChannelDataType: ChannelDataTypeNumeric,
		Aggregations: []string{AggLTTB}, SplitByTags: []string{"unit"}, TagFilters: []TagFilter{row("site", tagOpIn, "a")}}
	query := backend.DataQuery{RefID: "A", MaxDataPoints: 100, JSON: mustMarshal(qm),
		TimeRange: backend.TimeRange{From: time.Unix(130, 0), To: time.Unix(3480, 0)}}
	if _, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{query})); err != nil {
		t.Fatal(err)
	}
	if len(tags.valRequests) != 1 {
		t.Fatalf("%d tag value calls, want 1", len(tags.valRequests))
	}
	sent := tags.valRequests[0]
	if want := tagSearchFilters("speed", time.Unix(0, 0), time.Unix(3600, 0)); !reflect.DeepEqual(sent.Filters, want) {
		t.Errorf("filters = %+v, want %+v", sent.Filters, want)
	}
	gotScope, _ := json.Marshal(sent.Requests["0"].Scope)
	wantScope, _ := json.Marshal(buildDataset(qm))
	if string(gotScope) != string(wantScope) {
		t.Errorf("scope = %s, want %s", gotScope, wantScope)
	}
}

// infoRecordingLogger keeps the arguments of every Info call.
type infoRecordingLogger struct {
	sdklog.Logger
	mu    sync.Mutex
	infos map[string][]any
}

func (l *infoRecordingLogger) Info(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.infos[msg] = args
}

func (l *infoRecordingLogger) FromContext(context.Context) sdklog.Logger { return l }

func TestSplitRejectionIsLogged(t *testing.T) {
	logger := &infoRecordingLogger{Logger: sdklog.NewNullLogger(), infos: map[string][]any{}}
	previous := sdklog.DefaultLogger
	sdklog.DefaultLogger = logger
	t.Cleanup(func() { sdklog.DefaultLogger = previous })

	ds := splitTestDatasource(splitTags(map[string]int{"unit": 1500}, nil, nil), &mockComputeService{})
	req := alertRequest(newQueryRequest([]backend.DataQuery{splitQuery("A", []string{AggMin, AggMax}, 2000, "unit")}))
	if _, err := ds.QueryData(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	want := []any{"datasourceUid", "split-ds", "channel", "speed", "splitKeys", []string{"unit"}, "groups", 1001, "groupLimit", 1000,
		"aggregations", 2, "buckets", 2000, "estimatedValues", 4_004_000, "budget", maxAlertSplitValues, "fromAlert", true}
	if got := logger.infos["Split query over its size budget"]; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("logged %v, want %v", got, want)
	}
}

func TestSplitQueriesRunAlone(t *testing.T) {
	tags := splitTags(map[string]int{"unit": 2}, nil, nil)
	compute := &mockComputeService{batchComputeFunc: func(req computeapi1.BatchComputeWithUnitsRequest) (computeapi.BatchComputeWithUnitsResponse, error) {
		body, _ := json.Marshal(req)
		if len(req.Requests) == 1 && strings.Contains(string(body), "broken") {
			return computeapi.BatchComputeWithUnitsResponse{}, errors.New("API error: service unavailable")
		}
		return answerBySize(req)
	}}
	ds := splitTestDatasource(tags, compute)
	broken := splitQuery("B", []string{AggMean}, 1000, "broken")
	queries := []backend.DataQuery{splitQuery("A", []string{AggMean}, 1000, "unit"), broken, splitQuery("C", []string{AggMean}, 1000), splitQuery("D", []string{AggMean}, 1000)}
	resp, err := ds.QueryData(context.Background(), newQueryRequest(queries))
	if err != nil {
		t.Fatal(err)
	}
	if got := slices.Sorted(slices.Values(batchSizes(compute))); !slices.Equal(got, []int{1, 1, 2}) {
		t.Errorf("compute calls carried %v queries, want each split alone and the others together", got)
	}
	for _, refID := range []string{"A", "C", "D"} {
		if r := resp.Responses[refID]; r.Error != nil || len(r.Frames) == 0 {
			t.Errorf("%s: error %v, want frames", refID, r.Error)
		}
	}
	if resp.Responses["B"].Error == nil {
		t.Error("B: want the failed call's error")
	}
	// Only the split queries count tag values.
	for _, r := range tags.valRequests {
		if key := string(r.TagName); key != "unit" && key != "broken" {
			t.Errorf("counted values of %q, want only split keys", key)
		}
	}
	if len(tags.valRequests) != 2 {
		t.Errorf("%d tag value calls, want one per split query", len(tags.valRequests))
	}
}

func TestSplitCountFailureFailsTheQuery(t *testing.T) {
	tags := splitTags(nil, nil, errors.New("tag search exploded"))
	compute := &mockComputeService{batchComputeFunc: answerBySize}
	ds := splitTestDatasource(tags, compute)
	query := []backend.DataQuery{splitQuery("A", []string{AggMean}, 1000, "unit")}
	for range 2 {
		resp, err := ds.QueryData(context.Background(), newQueryRequest(query))
		if err != nil {
			t.Fatal(err)
		}
		if got := resp.Responses["A"].Error; got == nil || !strings.Contains(got.Error(), "tag search exploded") {
			t.Fatalf("error = %v, want the count call's error", got)
		}
	}
	if compute.batchComputeCalls != 0 {
		t.Errorf("%d compute calls, want none", compute.batchComputeCalls)
	}
	if len(tags.valRequests) != 2 {
		t.Errorf("%d tag value calls for two runs, want the failure not cached", len(tags.valRequests))
	}
}

func TestSplitGroupCountCache(t *testing.T) {
	qm := func(to int64) NominalQueryModel {
		return NominalQueryModel{DatasetRid: splitTestDataset, Channel: "speed", Aggregations: []string{AggMean}, Points: pointBudget{Count: 10},
			Range: backend.TimeRange{From: time.Unix(0, 0), To: time.Unix(to, 0)}}
	}
	apiKey := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "key"}}
	oauth := func(user string) *models.PluginSettings {
		return &models.PluginSettings{AuthMode: "oauth", Secrets: &models.SecretPluginSettings{AuthToken: nominalToken(user, 1)}}
	}
	type lookup struct {
		ctx    context.Context
		config *models.PluginSettings
		qm     NominalQueryModel
		key    string
		limit  int
	}
	background := context.Background()
	tests := []struct {
		name      string
		lookups   []lookup
		wantCalls int
	}{
		{"repeat is cached", []lookup{{background, apiKey, qm(60), "unit", 100}, {background, apiKey, qm(60), "unit", 100}}, 1},
		{"same 5 minutes is cached", []lookup{{background, apiKey, qm(60), "unit", 100}, {background, apiKey, qm(240), "unit", 100}}, 1},
		{"other 5 minutes is counted again", []lookup{{background, apiKey, qm(60), "unit", 100}, {background, apiKey, qm(400), "unit", 100}}, 2},
		{"keys are counted apart", []lookup{{background, apiKey, qm(60), "unit", 100}, {background, apiKey, qm(60), "site", 100}}, 2},
		{"limits are counted apart", []lookup{{background, apiKey, qm(60), "unit", 100}, {background, apiKey, qm(60), "unit", 200}}, 2},
		{"same signed-in user is cached", []lookup{{oauthTestContext("alice"), oauth("alice"), qm(60), "unit", 100}, {oauthTestContext("alice"), oauth("alice"), qm(60), "unit", 100}}, 1},
		{"signed-in users are counted apart", []lookup{{oauthTestContext("alice"), oauth("alice"), qm(60), "unit", 100}, {oauthTestContext("bob"), oauth("bob"), qm(60), "unit", 100}}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tags := splitTags(map[string]int{"unit": 5, "site": 3}, nil, nil)
			ds := splitTestDatasource(tags, nil)
			for _, l := range tt.lookups {
				if _, err := ds.splitGroupCount(l.ctx, l.config, l.qm, []string{l.key}, l.limit); err != nil {
					t.Fatal(err)
				}
			}
			if len(tags.valRequests) != tt.wantCalls {
				t.Errorf("%d tag value calls, want %d", len(tags.valRequests), tt.wantCalls)
			}
		})
	}
}

// An alert rule gets every split series, while a dashboard keeps its display cut.
func TestSplitSeriesLimitByCaller(t *testing.T) {
	const groups = 600
	table := splitBenchmarkTable(groups, 3)
	for _, alert := range []bool{false, true} {
		t.Run(fmt.Sprintf("alert=%v", alert), func(t *testing.T) {
			compute := &mockComputeService{batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{Results: []computeapi.ComputeWithUnitsResult{{
				ComputeResult: computeapi.NewComputeNodeResultFromSuccess(computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: table})),
			}}}}
			ds := splitTestDatasource(splitTags(map[string]int{"serial": groups}, nil, nil), compute)
			req := newQueryRequest([]backend.DataQuery{splitQuery("A", []string{AggMean}, 1000, "serial")})
			want := maxSplitSeries
			if alert {
				alertRequest(req)
				want = groups
			}
			resp, err := ds.QueryData(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			got := resp.Responses["A"]
			if got.Error != nil || len(got.Frames) != want {
				t.Fatalf("error %v, %d frames, want %d", got.Error, len(got.Frames), want)
			}
			truncated := slices.ContainsFunc(got.Frames[0].Meta.Notices, func(n data.Notice) bool { return strings.Contains(n.Text, "tag combinations") })
			if truncated == alert {
				t.Errorf("truncation notice = %v, want %v", truncated, !alert)
			}
		})
	}
}
