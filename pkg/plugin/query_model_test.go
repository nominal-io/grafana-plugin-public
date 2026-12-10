package plugin

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	runv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/run/v1"
)

func TestPrepareQueryDefaultsAggregations(t *testing.T) {
	ds := withCatalog(&Datasource{})
	config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	query := backend.DataQuery{
		RefID: "A",
		JSON: mustMarshal(NominalQueryModel{
			AssetRid:      "ri.scout.main.asset.1",
			Channel:       "temperature",
			DataScopeName: "default",
		}),
	}

	prepared, prepErr := prepareOne(newTestQueryExecution(ds, config), query)
	if prepErr != nil {
		t.Fatalf("unexpected preparation error: %v", prepErr.Error)
	}

	if prepared.Kind != preparedQueryBatchable {
		t.Fatalf("expected batchable query, got kind %d", prepared.Kind)
	}
	if prepared.Model.AssetRid != "ri.scout.main.asset.1" {
		t.Errorf("AssetRid = %q, want resolved asset RID", prepared.Model.AssetRid)
	}
	if prepared.Model.Channel != "temperature" {
		t.Errorf("Channel = %q, want temperature", prepared.Model.Channel)
	}
	if prepared.Model.DataScopeName != "default" {
		t.Errorf("DataScopeName = %q, want default", prepared.Model.DataScopeName)
	}
	if prepared.Model.ExplicitAggregations {
		t.Error("expected defaulted aggregations to be marked implicit")
	}
	if len(prepared.Model.Aggregations) != 1 || prepared.Model.Aggregations[0] != AggMean {
		t.Fatalf("Aggregations = %v, want [%s]", prepared.Model.Aggregations, AggMean)
	}
}

// Dashboards saved by older plugin versions carry "buckets": 1000 in each query.
func TestPrepareQueryIgnoresSavedBuckets(t *testing.T) {
	config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	query := backend.DataQuery{
		RefID:         "A",
		JSON:          []byte(`{"assetRid":"ri.scout.main.asset.1","channel":"temperature","dataScopeName":"default","channelDataType":"numeric","buckets":1000}`),
		MaxDataPoints: 2500,
	}
	prepared, prepErr := prepareOne(newTestQueryExecution(withCatalog(&Datasource{}), config), query)
	if prepErr != nil {
		t.Fatalf("unexpected preparation error: %v", prepErr.Error)
	}
	if prepared.Model.Points.Count != 2500 {
		t.Errorf("point count = %d, want maxDataPoints 2500", prepared.Model.Points.Count)
	}
}

func TestPrepareQueryAggregationRules(t *testing.T) {
	ds := withCatalog(&Datasource{})
	config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	array := func(dataType, index, source string, aggregations ...string) NominalQueryModel {
		return NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "joints", ChannelDataType: dataType,
			ArrayIndex: index, ArrayIndexSource: source, Aggregations: aggregations}
	}

	tests := []struct {
		name                  string
		model                 NominalQueryModel
		wantErr               string
		wantAggregations      []string
		wantExplicit          bool
		wantPreparedQueryKind preparedQueryKind
	}{
		{
			name: "explicit numeric aggregations are deduped in order",
			model: NominalQueryModel{
				AssetRid:        "ri.scout.main.asset.1",
				Channel:         "temperature",
				DataScopeName:   "default",
				ChannelDataType: "numeric",
				Aggregations:    []string{AggMin, AggMax, AggMin},
			},
			wantAggregations:      []string{AggMin, AggMax},
			wantExplicit:          true,
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name: "invalid numeric aggregation is rejected",
			model: NominalQueryModel{
				AssetRid:        "ri.scout.main.asset.1",
				Channel:         "temperature",
				DataScopeName:   "default",
				ChannelDataType: "numeric",
				Aggregations:    []string{"BOGUS"},
			},
			wantErr: "unsupported aggregation \"BOGUS\"; valid options are COUNT, FIRST_POINT, LAST_POINT, LTTB, MAX, MEAN, MIN, VARIANCE",
		},
		{
			name:             "LTTB is accepted as a raw numeric selection",
			model:            NominalQueryModel{AssetRid: "ri.scout.main.asset.1", Channel: "temperature", DataScopeName: "default", ChannelDataType: "numeric", Aggregations: []string{AggLTTB}},
			wantAggregations: []string{AggLTTB}, wantExplicit: true, wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name:             "repeated LTTB is accepted",
			model:            NominalQueryModel{AssetRid: "ri.scout.main.asset.1", Channel: "temperature", DataScopeName: "default", ChannelDataType: "numeric", Aggregations: []string{AggLTTB, AggLTTB}},
			wantAggregations: []string{AggLTTB}, wantExplicit: true, wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name:    "LTTB cannot be combined with bucket aggregation",
			model:   NominalQueryModel{AssetRid: "ri.scout.main.asset.1", Channel: "temperature", DataScopeName: "default", ChannelDataType: "numeric", Aggregations: []string{AggMean, AggLTTB}},
			wantErr: "LTTB cannot be combined",
		},
		{
			name:    "a query without a source fails validation",
			model:   NominalQueryModel{Channel: "temperature"},
			wantErr: "Query validation failed",
		},
		{
			name:    "a log search regex that does not compile is rejected",
			model:   NominalQueryModel{AssetRid: "ri.scout.main.asset.1", Channel: "app.logs", DataScopeName: "default", ChannelDataType: "log", LogSearchMode: logSearchRegex, LogSearch: "("},
			wantErr: "Log search regex does not compile",
		},
		{
			name: "string channels skip numeric aggregation validation",
			model: NominalQueryModel{
				AssetRid:        "ri.scout.main.asset.1",
				Channel:         "state",
				DataScopeName:   "default",
				ChannelDataType: "string",
				Aggregations:    []string{"BOGUS"},
			},
			wantAggregations:      []string{"BOGUS"},
			wantExplicit:          true,
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name: "log channels skip numeric aggregation validation",
			model: NominalQueryModel{
				AssetRid:        "ri.scout.main.asset.1",
				Channel:         "app.logs",
				DataScopeName:   "default",
				ChannelDataType: "log",
				Aggregations:    []string{"BOGUS"},
			},
			wantAggregations:      []string{"BOGUS"},
			wantExplicit:          true,
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name:    "a struct channel query without a field path is rejected",
			model:   NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose", ChannelDataType: "struct", StructFieldPath: " "},
			wantErr: "Channel `pose` is a struct channel. Set a field path to read one of its fields.",
		},
		{
			name:    "a malformed struct field path is rejected",
			model:   NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose", ChannelDataType: "struct", StructFieldPath: "meta..x"},
			wantErr: "Field path `meta..x` is not valid. Use keys separated by dots and [n] for array elements, for example items[0].value.",
		},
		{
			name:    "a struct field path with an unknown variable is rejected",
			model:   NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose", ChannelDataType: "struct", StructFieldPath: "meta.$field"},
			wantErr: "No variable named `$field`.",
		},
		{
			name:    "a multi-value field path variable is rejected",
			model:   NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose", ChannelDataType: "struct", StructFieldPath: "{a,b}", StructFieldPathSource: "$field"},
			wantErr: "Field path is `$field`, currently `{a,b}`. The field path takes a single value.",
		},
		{
			name:    "an empty field path variable is named",
			model:   NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose", ChannelDataType: "struct", StructFieldPathSource: "$field"},
			wantErr: "Field path is `$field`, currently empty. Check that variable.",
		},
		{
			name:                  "a field path variable that resolved is accepted",
			model:                 NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose", ChannelDataType: "struct", StructFieldPath: "meta.x", StructFieldPathSource: "meta.$field"},
			wantAggregations:      []string{AggMean},
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name:    "a struct field of another type is rejected",
			model:   NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose", ChannelDataType: "struct", StructFieldPath: "x", StructFieldType: "log"},
			wantErr: "Field type `log` is not numeric or string.",
		},
		{
			name:                  "a numeric struct field takes numeric aggregations",
			model:                 NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose", ChannelDataType: "struct", StructFieldPath: "meta.span.max"},
			wantAggregations:      []string{AggMean},
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name:                  "a string struct field skips numeric aggregation validation",
			model:                 NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose", ChannelDataType: "struct", StructFieldPath: "meta.site", StructFieldType: "string", Aggregations: []string{"BOGUS"}},
			wantAggregations:      []string{"BOGUS"},
			wantExplicit:          true,
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name:                  "a double array element takes numeric aggregations, at index 0 when none is set",
			model:                 array("double_array", "", ""),
			wantAggregations:      []string{AggMean},
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name:                  "a string array element skips numeric aggregation validation",
			model:                 array("string_array", "2", "", "BOGUS"),
			wantAggregations:      []string{"BOGUS"},
			wantExplicit:          true,
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name:                  "an index variable that resolved is accepted",
			model:                 array("double_array", "3", "$index"),
			wantAggregations:      []string{AggMean},
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{name: "a negative index is rejected", model: array("double_array", "-1", ""), wantErr: "Index is `-1`. The index takes a single whole number, 0 or more."},
		{name: "a signed index is rejected", model: array("double_array", "+1", ""), wantErr: "Index is `+1`. The index takes a single whole number, 0 or more."},
		{name: "an index past 32 bits is rejected", model: array("double_array", "2147483648", ""), wantErr: "Index is `2147483648`. The index takes a single whole number, 0 or more."},
		{name: "the largest 32-bit index is accepted", model: array("double_array", "2147483647", ""), wantAggregations: []string{AggMean}, wantPreparedQueryKind: preparedQueryBatchable},
		{name: "a fractional index is rejected", model: array("double_array", "1.5", ""), wantErr: "Index is `1.5`. The index takes a single whole number, 0 or more."},
		{name: "an index with an unknown variable is rejected", model: array("string_array", "$index", ""), wantErr: "No variable named `$index`."},
		{name: "an empty index variable is named", model: array("double_array", "", "$index"), wantErr: "Index is `$index`, currently empty. Check that variable."},
		{
			name:    "a multi-value index variable is rejected",
			model:   array("double_array", "{1,2}", "$index"),
			wantErr: "Index is `$index`, currently `{1,2}`. The index takes a single whole number, 0 or more.",
		},
		{
			name:    "query without a source is rejected",
			model:   NominalQueryModel{},
			wantErr: "query must have a channel and an asset, run or dataset",
		},
		{
			name: "dataset channel query is batchable without a data scope",
			model: NominalQueryModel{
				DatasetRid: "ri.catalog.main.dataset.1",
				Channel:    "temperature",
			},
			wantAggregations:      []string{AggMean},
			wantPreparedQueryKind: preparedQueryBatchable,
		},
		{
			name: "asset channel query without data scope is rejected",
			model: NominalQueryModel{
				AssetRid: "ri.scout.main.asset.1",
				Channel:  "temperature",
			},
			wantErr: "dataScopeName is required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			query := backend.DataQuery{RefID: "A", JSON: mustMarshal(tt.model)}
			prepared, prepErr := prepareOne(newTestQueryExecution(ds, config), query)

			if tt.wantErr != "" {
				if prepErr == nil {
					t.Fatalf("expected preparation error containing %q, got nil", tt.wantErr)
				}
				if !strings.Contains(prepErr.Error.Error(), tt.wantErr) {
					t.Fatalf("preparation error = %v, want containing %q", prepErr.Error, tt.wantErr)
				}
				if prepErr.Status != backend.StatusBadRequest || prepErr.ErrorSource != backend.ErrorSourceDownstream {
					t.Errorf("status = %d, source = %v; want %d downstream", prepErr.Status, prepErr.ErrorSource, backend.StatusBadRequest)
				}
				return
			}
			if prepErr != nil {
				t.Fatalf("unexpected preparation error: %v", prepErr.Error)
			}
			if prepared.Kind != tt.wantPreparedQueryKind {
				t.Fatalf("prepared kind = %d, want %d", prepared.Kind, tt.wantPreparedQueryKind)
			}
			if prepared.Model.ExplicitAggregations != tt.wantExplicit {
				t.Errorf("ExplicitAggregations = %v, want %v", prepared.Model.ExplicitAggregations, tt.wantExplicit)
			}
			if fmt.Sprint(prepared.Model.Aggregations) != fmt.Sprint(tt.wantAggregations) {
				t.Errorf("Aggregations = %v, want %v", prepared.Model.Aggregations, tt.wantAggregations)
			}
		})
	}
}

// A query whose channel or source a variable picked, or that has no saved type, takes the channel's
// type from a lookup. Any other query keeps its saved type with no lookup.
// Field paths follow Compute's grammar: keys and [n] indices with a dot or nothing between them.
func TestStructFieldPathSyntax(t *testing.T) {
	for _, tt := range []struct {
		path  string
		valid bool
	}{
		{"meta.span.max", true},
		{"items[0].value", true},
		{"[0]", true},
		{"[0][1]", true},
		{"a.[0]", true},
		{"a[0]b", true},
		{"0", true},
		{"key with spaces", true},
		{"a[2147483647]", true},
		{".a", false},
		{"a.", false},
		{"meta..x", false},
		{"a[]", false},
		{"a[x]", false},
		{"a[-1]", false},
		{"a]b", false},
		{"a[0", false},
		{"a[2147483648]", false},
	} {
		t.Run(tt.path, func(t *testing.T) {
			qm := NominalQueryModel{Channel: "pose", ChannelDataType: ChannelDataTypeStruct, StructFieldPath: tt.path}
			err := qm.structFieldError()
			if tt.valid && err != nil {
				t.Errorf("error = %v, want none", err)
			}
			if !tt.valid && (err == nil || !strings.Contains(err.Error(), "is not valid")) {
				t.Errorf("error = %v, want a not-valid error", err)
			}
		})
	}
}

func TestPrepareQueryChannelType(t *testing.T) {
	regexRow := []TagFilter{{"site", "=~", []string{"a.*"}}}
	channel := templateSources{Channel: "$channel"}
	source := templateSources{AssetRid: "$asset"}
	tests := []struct {
		name       string
		channel    string
		saved      string
		templated  templateSources
		seriesType api.SeriesDataType_Value
		tagFilters []TagFilter
		logSearch  string
		want       string
		wantErr    string
	}{
		{"templated string channel saved as numeric", "state", "numeric", channel, api.SeriesDataType_STRING, nil, "", "string", ""},
		{"string channel in a templated source", "state", "numeric", source, api.SeriesDataType_STRING, nil, "", "string", ""},
		{"string channel with no saved type", "state", "", templateSources{}, api.SeriesDataType_STRING, nil, "", "string", ""},
		{"saved type of a literal channel is kept", "state", "numeric", templateSources{}, api.SeriesDataType_STRING, nil, "", "numeric", ""},
		// Tag rules follow the looked-up type, not the saved one.
		{"log channel saved as numeric accepts a regex row", "app.logs", "numeric", channel, api.SeriesDataType_LOG, regexRow, "", "log", ""},
		{"numeric channel saved as log rejects a regex row", "temp", "log", source, api.SeriesDataType_DOUBLE, regexRow, "", "", "Channel `temp` is numeric in this source, but the query's filters were written for a log channel."},
		{"numeric channel saved as log rejects a message search", "temp", "log", source, api.SeriesDataType_DOUBLE, nil, "error", "", "Channel `temp` is numeric in this source, but the query's filters were written for a log channel."},
		{"struct channel saved as numeric needs a field path", "pose", "numeric", channel, api.SeriesDataType_STRUCT, nil, "", "", "Channel `pose` is a struct channel. Set a field path to read one of its fields."},
		{"string array channel saved as string reads an element", "tags", "string", channel, api.SeriesDataType_STRING_ARRAY, nil, "", "string_array", ""},
		{"video channel is rejected", "clip", "numeric", channel, api.SeriesDataType_VIDEO, nil, "", "", "Channel `clip` is a video channel. This data source can query numeric, string, log, struct and array channels."},
		{"unknown channel type is rejected", "blob", "", templateSources{}, api.SeriesDataType_UNKNOWN, nil, "", "", "Channel `blob` is an unknown channel. This data source can query numeric, string, log, struct and array channels."},
		{"saved struct type needs a field path", "pose", "struct", templateSources{}, api.SeriesDataType_STRUCT, nil, "", "", "Channel `pose` is a struct channel. Set a field path to read one of its fields."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assetRid := "ri.scout.main.asset.prepare1"
			dataSourceRid := "ri.scout.main.data-source.ds1"
			server := newTestAssetServer(t, map[string]SingleAssetResponse{
				assetRid: {
					Rid:   assetRid,
					Title: "Test Asset",
					DataScopes: []AssetDataScope{
						{DataScopeName: "default", DataSource: AssetDataSource{Type: "dataset", Dataset: &dataSourceRid}},
					},
				},
			}, nil)
			defer server.Close()

			metadata := &mockChannelMetadata{types: map[string]api.SeriesDataType_Value{dataSourceRid + "/" + tt.channel: tt.seriesType}}
			ds := withCatalog(&Datasource{
				channelMetadata:    metadata,
				resourceHTTPClient: server.Client(),
			})
			config := &models.PluginSettings{
				BaseUrl: server.URL,
				Secrets: &models.SecretPluginSettings{
					AuthToken: "test-key",
				},
			}
			query := backend.DataQuery{
				RefID: "A",
				JSON: mustMarshal(NominalQueryModel{
					AssetRid:        assetRid,
					Channel:         tt.channel,
					DataScopeName:   "default",
					ChannelDataType: tt.saved,
					TemplateSources: tt.templated,
					Aggregations:    []string{AggMean},
					TagFilters:      tt.tagFilters,
					LogSearch:       tt.logSearch,
				}),
			}

			prepared, prepErr := prepareOne(newTestQueryExecution(ds, config), query)
			wantCalls := 1
			if tt.saved != "" && tt.templated == (templateSources{}) {
				wantCalls = 0
			}
			if got := len(metadata.calls()); got != wantCalls {
				t.Errorf("metadata calls = %d, want %d", got, wantCalls)
			}
			if tt.wantErr != "" {
				if prepErr == nil || prepErr.Error.Error() != tt.wantErr {
					t.Fatalf("response = %v, want error %q", prepErr, tt.wantErr)
				}
				if prepErr.Status != backend.StatusBadRequest || prepErr.ErrorSource != backend.ErrorSourceDownstream {
					t.Errorf("status = %d, source = %v; want 400 downstream", prepErr.Status, prepErr.ErrorSource)
				}
				return
			}
			if prepErr != nil {
				t.Fatalf("unexpected preparation error: %v", prepErr.Error)
			}
			if prepared.Model.ChannelDataType != tt.want {
				t.Fatalf("ChannelDataType = %q, want %s", prepared.Model.ChannelDataType, tt.want)
			}
		})
	}
}

func TestLogChannelSkipsAggregationValidation(t *testing.T) {
	mockService := &mockComputeService{
		batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
			Results: []computeapi.ComputeWithUnitsResult{
				createMockPagedLogResult([]string{"test entry"}, []map[string]string{{"k": "v"}}, nil),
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

	// A log query with no aggregations must neither get the default ["MEAN"]
	// nor be rejected.
	req := newQueryRequest([]backend.DataQuery{
		{
			RefID:     "A",
			JSON:      mustMarshal(NominalQueryModel{AssetRid: "ri.nominal.main.asset.test", Channel: "app.logs", DataScopeName: "default", ChannelDataType: "log"}),
			TimeRange: timeRange,
		},
	})

	resp, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	response, ok := resp.Responses["A"]
	if !ok {
		t.Fatal("expected response for refID A")
	}
	// No StatusBadRequest about aggregations.
	if response.Status == backend.StatusBadRequest {
		t.Errorf("log query was rejected with bad request: %v", response.Error)
	}
	// Should produce a log frame, not a numeric frame.
	if len(response.Frames) != 1 {
		t.Fatalf("expected 1 frame, got %d", len(response.Frames))
	}
	if response.Frames[0].Meta == nil || response.Frames[0].Meta.Type != data.FrameTypeLogLines {
		t.Errorf("expected FrameTypeLogLines, got %v", response.Frames[0].Meta)
	}
}

func TestValidateQueryComputeSource(t *testing.T) {
	const (
		dataset = "ri.catalog.main.dataset.1"
		asset   = "ri.scout.main.asset.1"
		run     = "ri.scout.main.run.1"
	)
	assetSrc := templateSources{AssetRid: "$asset"}
	tests := []struct {
		name    string
		qm      NominalQueryModel
		wantErr string // substring; "" means valid
	}{
		{"dataset only", NominalQueryModel{DatasetRid: dataset, Channel: "c"}, ""},
		{"asset only", NominalQueryModel{AssetRid: asset, Channel: "c", DataScopeName: "s"}, ""},
		{"asset on an instance named like a RID prefix", NominalQueryModel{AssetRid: "ri.scout.cerebri.asset.1", Channel: "c", DataScopeName: "s"}, ""},
		{"both", NominalQueryModel{DatasetRid: dataset, AssetRid: asset, Channel: "c", DataScopeName: "s"}, "dataset, or from an asset or a run, not both"},
		{"dataset and run", NominalQueryModel{DatasetRid: dataset, RunRid: run, Channel: "c", DataScopeName: "s"}, "dataset, or from an asset or a run, not both"},
		{"run only", NominalQueryModel{RunRid: run, Channel: "c", DataScopeName: "s"}, ""},
		{"run and asset", NominalQueryModel{RunRid: run, AssetRid: asset, Channel: "c", DataScopeName: "s"}, ""},
		{"run needs a data scope", NominalQueryModel{RunRid: run, Channel: "c"}, "dataScopeName is required"},
		{"asset RID in run field", NominalQueryModel{RunRid: asset, Channel: "c", DataScopeName: "s"}, "`" + asset + "` is not a run RID."},
		{"templated run multi-value", NominalQueryModel{RunRid: "{" + run + ",ri.scout.main.run.2}", Channel: "c", DataScopeName: "s", TemplateSources: templateSources{RunRid: "$run"}}, "Run `$run` has 2 values. The Run field needs one run."},
		{"templated run resolves empty with an asset", NominalQueryModel{AssetRid: asset, Channel: "c", DataScopeName: "s", TemplateSources: templateSources{RunRid: "$run"}}, "Run is `$run`, currently empty. Check that variable."},
		{"templated run on All or empty without an asset", NominalQueryModel{Channel: "c", DataScopeName: "s", TemplateSources: templateSources{RunRid: "$run"}}, "Run is `$run`, which is on All or empty. Pick an asset, or pick one run."},
		{"neither", NominalQueryModel{Channel: "c"}, "channel and an asset, run or dataset"},
		{"dataset without channel", NominalQueryModel{DatasetRid: dataset}, "channel and an asset, run or dataset"},
		{"literal asset RID in dataset field", NominalQueryModel{DatasetRid: asset, Channel: "c"}, "`" + asset + "` is not a dataset RID."},
		{"literal dataset RID in asset field", NominalQueryModel{AssetRid: dataset, Channel: "c", DataScopeName: "s"}, "`" + dataset + "` is not an asset RID."},
		{"padded literal dataset RID", NominalQueryModel{DatasetRid: " " + dataset + " ", Channel: "c"}, "is not a dataset RID."},
		{"templated asset resolves to a non-RID", NominalQueryModel{AssetRid: "*", Channel: "c", DataScopeName: "s", TemplateSources: assetSrc}, "Check that variable."},
		{"templated asset resolves empty", NominalQueryModel{AssetRid: "", Channel: "c", DataScopeName: "s", TemplateSources: assetSrc}, "Asset is `$asset`, currently empty. Check that variable."},
		{"templated asset unknown variable", NominalQueryModel{AssetRid: "$asset", Channel: "c", DataScopeName: "s", TemplateSources: assetSrc}, "No variable named `$asset`."},
		{"templated asset names the variable that did not resolve", NominalQueryModel{AssetRid: asset + "${b}", Channel: "c", DataScopeName: "s", TemplateSources: templateSources{AssetRid: "${a}${b}"}}, "No variable named `$b`."},
		{"templated asset multi-value", NominalQueryModel{AssetRid: "{" + asset + ",ri.scout.main.asset.2}", Channel: "c", DataScopeName: "s", TemplateSources: assetSrc}, "Asset `$asset` has 2 values. The Asset field needs one asset."},
		{"templated asset multi-value in regex format", NominalQueryModel{AssetRid: `(ri\.scout\.main\.asset\.1|ri\.scout\.main\.asset\.2)`, Channel: "c", DataScopeName: "s", TemplateSources: templateSources{AssetRid: "${asset:regex}"}}, "Asset `${asset:regex}` has 2 values."},
		{"templated asset", NominalQueryModel{AssetRid: asset, Channel: "c", DataScopeName: "s", TemplateSources: assetSrc}, ""},
		{"templated asset multi-value with one run", NominalQueryModel{AssetRid: "{" + asset + ",ri.scout.main.asset.2}", RunRid: run, Channel: "c", DataScopeName: "s", TemplateSources: assetSrc}, ""},
		{"templated asset multi-value in regex format with one run", NominalQueryModel{AssetRid: `(ri\.scout\.main\.asset\.1|ri\.scout\.main\.asset\.2)`, RunRid: run, Channel: "c", DataScopeName: "s", TemplateSources: templateSources{AssetRid: "${asset:regex}"}}, ""},
		{"templated dataset multi-value", NominalQueryModel{DatasetRid: "{" + dataset + ",ri.catalog.main.dataset.2}", Channel: "c", TemplateSources: templateSources{DatasetRid: "$ds"}}, "Dataset `$ds` has 2 values. The Dataset field needs one dataset."},
		// Expression panels send the interpolated query without the variable's name.
		{"multi-value without its source", NominalQueryModel{AssetRid: "{" + asset + ",ri.scout.main.asset.2}", Channel: "c", DataScopeName: "s"}, "Asset has 2 values. The Asset field needs one asset."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := newTestQueryExecution(withCatalog(&Datasource{}), nil).validateQuery(tt.qm)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestNormalizeTagFilters(t *testing.T) {
	tests := []struct {
		name     string
		dataType string
		rows     []TagFilter
		search   string
		mode     string
		split    []string
		wantRows []TagFilter
		wantKeys []string
		wantErr  string
	}{
		{name: "no rows", dataType: ChannelDataTypeNumeric, rows: nil, wantRows: []TagFilter{}},
		{name: "empty row dropped", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{}, {Operator: "="}, {"site", "=", []string{"a"}}}, wantRows: []TagFilter{{"site", "=", []string{"a"}}}},
		{name: "not-in on enum", dataType: ChannelDataTypeString, rows: []TagFilter{{"site", "!=", []string{"a", "b"}}}, wantRows: []TagFilter{{"site", "!=", []string{"a", "b"}}}},
		{name: "values may hold separators", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{"site", "=", []string{"a,b|c"}}}, wantRows: []TagFilter{{"site", "=", []string{"a,b|c"}}}},
		{name: "hidden key allowed", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{"RUN_RID", "=", []string{"r"}}}, wantRows: []TagFilter{{"RUN_RID", "=", []string{"r"}}}},
		{name: "equals without values kept", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{"site", "=", nil}}, wantRows: []TagFilter{{"site", "=", nil}}},
		{name: "not-equals without values dropped", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{"site", "!=", nil}, {"mode", "=", []string{"a"}}}, wantRows: []TagFilter{{"mode", "=", []string{"a"}}}},
		{name: "values without key", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{"", "=", []string{"a"}}}, wantErr: "no tag key"},
		{name: "unsupported operator", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{"site", ">=", []string{"a"}}}, wantErr: "Tag filter `site` uses `>=`, which is not supported."},
		{name: "regex on numeric", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{"site", "=~", []string{"a.*"}}}, wantErr: "Tag filter `site` uses `=~`, which only log queries support."},
		{name: "dollar sign in value", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{"site", "=", []string{"$GPGGA"}}}, wantRows: []TagFilter{{"site", "=", []string{"$GPGGA"}}}},
		{name: "unresolved variable in key", dataType: ChannelDataTypeNumeric, rows: []TagFilter{{"${key}", "=", []string{"a"}}}, wantErr: "Tag key `${key}` has no value."},
		{name: "unresolved variable in split key", dataType: ChannelDataTypeString, split: []string{"site", "$key"}, wantErr: "No variable named `$key`."},
		{name: "blank split keys dropped", dataType: ChannelDataTypeNumeric, split: []string{"", " ", "site"}, wantRows: []TagFilter{}, wantKeys: []string{"site"}},
		{name: "log ignores split keys", dataType: ChannelDataTypeLog, split: []string{"$key"}, wantRows: []TagFilter{}, wantKeys: []string{"$key"}},
		{name: "log accepts every operator", dataType: ChannelDataTypeLog, rows: []TagFilter{{"a", "=", []string{"x", "y"}}, {"b", "!=", []string{"x"}}, {"c", "=~", []string{"a.*"}}, {"d", "!~", []string{"a.*"}}}, wantRows: []TagFilter{{"a", "=", []string{"x", "y"}}, {"b", "!=", []string{"x"}}, {"c", "=~", []string{"a.*"}}, {"d", "!~", []string{"a.*"}}}},
		{name: "log regex that does not compile", dataType: ChannelDataTypeLog, rows: []TagFilter{{"site", "=~", []string{"a("}}}, wantErr: "Tag filter `site` regex does not compile: error parsing regexp"},
		{name: "regex rows without values dropped", dataType: ChannelDataTypeLog, rows: []TagFilter{{"a", "=~", nil}, {"b", "!~", nil}}, wantRows: []TagFilter{}},
		{name: "log regex with two values", dataType: ChannelDataTypeLog, rows: []TagFilter{{"site", "=~", []string{"a", "b"}}}, wantErr: "takes one pattern"},
		{name: "log dollar sign in regex value", dataType: ChannelDataTypeLog, rows: []TagFilter{{"site", "=~", []string{"^$GPGGA$"}}}, wantRows: []TagFilter{{"site", "=~", []string{"^$GPGGA$"}}}},
		{name: "valid log search regex", dataType: ChannelDataTypeLog, search: "(?i)err(or)?", mode: "regex", wantRows: []TagFilter{}},
		{name: "invalid log search regex", dataType: ChannelDataTypeLog, search: "err(", mode: "regex", wantErr: "Log search regex does not compile"},
		{name: "default search mode is not compiled", dataType: ChannelDataTypeLog, search: "err(", wantRows: []TagFilter{}},
		{name: "other channel types ignore the search", dataType: ChannelDataTypeNumeric, search: "err(", mode: "regex", wantRows: []TagFilter{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qm := NominalQueryModel{ChannelDataType: tt.dataType, TagFilters: tt.rows, LogSearch: tt.search, LogSearchMode: tt.mode, SplitByTags: tt.split}
			err := normalizeTagFilters(&qm)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(qm.TagFilters, tt.wantRows) {
				t.Errorf("TagFilters = %v, want %v", qm.TagFilters, tt.wantRows)
			}
			if !reflect.DeepEqual(qm.SplitByTags, tt.wantKeys) {
				t.Errorf("SplitByTags = %v, want %v", qm.SplitByTags, tt.wantKeys)
			}
		})
	}
}

func TestAdHocFiltersNarrowTheDatasetExceptOnLogs(t *testing.T) {
	own, adHoc := TagFilter{"site", "=", []string{"a"}}, TagFilter{"vehicle", "!=", []string{"b"}}
	for _, tt := range []struct {
		dataType string
		want     []TagFilter
	}{
		{ChannelDataTypeNumeric, []TagFilter{own, adHoc}},
		{ChannelDataTypeLog, nil},
	} {
		qm := NominalQueryModel{ChannelDataType: tt.dataType, TagFilters: []TagFilter{own}, AdHocFilters: []TagFilter{adHoc}}
		if err := normalizeTagFilters(&qm); err != nil {
			t.Fatalf("%s: %v", tt.dataType, err)
		}
		if got := qm.datasetTagFilters(); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: dataset rows %v, want %v", tt.dataType, got, tt.want)
		}
	}
}

func TestRunClip(t *testing.T) {
	const start, end = int64(1_000_000), int64(2_000_000)
	closed, open := &runItem{StartMs: start, EndMs: new(end)}, &runItem{StartMs: start}
	span := func(from, to int64) backend.TimeRange {
		return backend.TimeRange{From: time.UnixMilli(from), To: time.UnixMilli(to)}
	}
	lastMs := time.UnixMilli(end + 1).Add(-time.Nanosecond)
	tests := []struct {
		name     string
		run      *runItem
		in       backend.TimeRange
		wantClip backend.TimeRange
	}{
		{"before the run", closed, span(0, start-1), span(start, start-1)},
		{"after the run", closed, span(end+1, end+9), backend.TimeRange{From: time.UnixMilli(end + 1), To: lastMs}},
		{"touches the start", closed, span(0, start), span(start, start)},
		{"touches the end", closed, span(end, end+9), backend.TimeRange{From: time.UnixMilli(end), To: lastMs}},
		{"inside the run", closed, span(start+1, end-1), span(start+1, end-1)},
		{"around the run", closed, span(0, end+9), backend.TimeRange{From: time.UnixMilli(start), To: lastMs}},
		{"open run, later range", open, span(end, end+9), span(end, end+9)},
		{"open run, earlier range", open, span(0, start-1), span(start, start-1)},
		{"open run, partial", open, span(0, end), span(start, end)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.run.clip(tt.in); !got.From.Equal(tt.wantClip.From) || !got.To.Equal(tt.wantClip.To) {
				t.Errorf("clip = %v to %v, want %v to %v", got.From.UnixMilli(), got.To.UnixMilli(), tt.wantClip.From.UnixMilli(), tt.wantClip.To.UnixMilli())
			}
		})
	}
}

func TestPrepareRunQueries(t *testing.T) {
	const (
		testRunMulti = "ri.scout.main.run.multi"
		testRunNone  = "ri.scout.main.run.none"
		testRunShort = "ri.scout.main.run.short"
	)
	otherAsset := "ri.scout.main.asset.other"
	runs := newFakeRunService()
	runs.runs[testRunB].Assets = []string{testAssetA}
	runs.runs[testRunShort] = &runv1.Run{Rid: testRunShort, Title: "Short", Assets: []string{testAssetA},
		StartTime: &runv1.UtcTimestamp{SecondsSinceEpoch: 1700000010},
		EndTime:   &runv1.UtcTimestamp{SecondsSinceEpoch: 1700000010, OffsetNanoseconds: new(int64(500_000))}}
	runs.runs[testRunMulti] = &runv1.Run{Rid: testRunMulti, Title: "Multi", Assets: []string{testAssetA, otherAsset, "ri.scout.main.asset.third"},
		StartTime: &runv1.UtcTimestamp{SecondsSinceEpoch: 1700000000}}
	runs.runs[testRunNone] = &runv1.Run{Rid: testRunNone, Title: "None", StartTime: &runv1.UtcTimestamp{SecondsSinceEpoch: 1700000000}}
	ds := withRunService(t, withCatalog(&Datasource{}), runs)

	// Run A covers 1700000000.25 to 1700000100 seconds.
	at := func(seconds int64) time.Time { return time.Unix(seconds, 0) }
	inside := backend.TimeRange{From: at(1700000020), To: at(1700000030)}
	before := backend.TimeRange{From: at(1699999000), To: at(1699999100)}
	overlapping := backend.TimeRange{From: at(1699999000), To: at(1700000050)}
	touching := backend.TimeRange{From: at(1699999000), To: time.UnixMilli(1700000000250)}
	base := NominalQueryModel{Channel: "c", DataScopeName: "s", ChannelDataType: ChannelDataTypeNumeric}
	with := func(edit func(*NominalQueryModel)) NominalQueryModel {
		qm := base
		edit(&qm)
		return qm
	}
	runAlone := with(func(qm *NominalQueryModel) { qm.RunRid = testRunA })

	tests := []struct {
		name      string
		qm        NominalQueryModel
		tr        backend.TimeRange
		wantErr   string
		wantMiss  string // the notice of a miss answered without compute
		wantAsset string
		wantRun   string
		wantRange backend.TimeRange
	}{
		{name: "a run alone takes its only asset", qm: runAlone, tr: inside, wantAsset: testAssetA, wantRun: testRunA, wantRange: inside},
		{name: "an asset in the run", qm: with(func(qm *NominalQueryModel) { qm.RunRid, qm.AssetRid = testRunA, testAssetA }), tr: inside, wantAsset: testAssetA, wantRun: testRunA, wantRange: inside},
		{name: "a range over the run start is clipped", qm: runAlone, tr: overlapping,
			wantAsset: testAssetA, wantRun: testRunA, wantRange: backend.TimeRange{From: time.UnixMilli(1700000000250), To: at(1700000050)}},
		{name: "an open run keeps the end", qm: with(func(qm *NominalQueryModel) { qm.RunRid = testRunB }), tr: backend.TimeRange{From: at(1699999000), To: at(1800000000)},
			wantAsset: testAssetA, wantRun: testRunB, wantRange: backend.TimeRange{From: at(1700000200), To: at(1800000000)}},
		{name: "a range over the run end keeps the run's last millisecond", qm: runAlone, tr: backend.TimeRange{From: at(1700000050), To: at(1700000200)},
			wantAsset: testAssetA, wantRun: testRunA, wantRange: backend.TimeRange{From: at(1700000050), To: at(1700000100).Add(time.Millisecond - time.Nanosecond)}},
		{name: "a range that starts at the run end is sent whole", qm: runAlone, tr: backend.TimeRange{From: at(1700000100), To: at(1700000200)},
			wantAsset: testAssetA, wantRun: testRunA, wantRange: backend.TimeRange{From: at(1700000100), To: at(1700000200)}},
		{name: "a range that ends at the run start is sent whole", qm: runAlone, tr: touching, wantAsset: testAssetA, wantRun: testRunA, wantRange: touching},
		{name: "a log range that touches the run is sent whole", qm: with(func(qm *NominalQueryModel) { qm.RunRid, qm.ChannelDataType = testRunA, ChannelDataTypeLog }), tr: touching,
			wantAsset: testAssetA, wantRun: testRunA, wantRange: backend.TimeRange{From: touching.From, To: touching.To.Add(time.Millisecond - time.Nanosecond)}},
		{name: "a run shorter than a millisecond is read with the whole range", qm: with(func(qm *NominalQueryModel) { qm.RunRid = testRunShort }), tr: overlapping,
			wantAsset: testAssetA, wantRun: testRunShort, wantRange: overlapping},
		{name: "contradictory rows outside the run still mark the miss", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.TagFilters = testRunA, []TagFilter{{"site", "=", []string{"a"}}, {"site", "=", []string{"b"}}}
		}), tr: before, wantMiss: `No data for channel "c" in data scope "s" with the tag filters site = a; site = b. Check the filters, the data scope and the time range.`},
		{name: "a numeric miss", qm: runAlone, tr: before, wantMiss: "Run Closed does not overlap this time range."},
		{name: "a log miss on the first page", qm: with(func(qm *NominalQueryModel) { qm.RunRid, qm.ChannelDataType = testRunA, ChannelDataTypeLog }), tr: before,
			wantMiss: "Run Closed does not overlap this time range."},
		{name: "a log miss on a scroll page", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.ChannelDataType, qm.ScrollPage = testRunA, ChannelDataTypeLog, true
		}), tr: before},
		{name: "a log scroll page reads from its line in the run", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.ChannelDataType, qm.ScrollPage, qm.ScrollID = testRunA, ChannelDataTypeLog, true, "1700000050000000000"
		}), tr: before, wantAsset: testAssetA, wantRun: testRunA, wantRange: backend.TimeRange{From: time.UnixMilli(1700000000250), To: at(1700000050)}},
		{name: "a run that does not exist", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.TemplateSources = testRunMissing, templateSources{RunRid: "$run"}
		}), tr: inside, wantErr: "Run `$run` not found."},
		{name: "an asset outside the run", qm: with(func(qm *NominalQueryModel) { qm.RunRid, qm.AssetRid = testRunA, otherAsset }), tr: inside,
			wantErr: "Asset `" + otherAsset + "` is not part of run Closed."},
		{name: "a run with several assets and none chosen", qm: with(func(qm *NominalQueryModel) { qm.RunRid = testRunMulti }), tr: inside,
			wantErr: "Run Multi has 3 assets. Choose one of them as the asset."},
		{name: "a run with no assets", qm: with(func(qm *NominalQueryModel) { qm.RunRid = testRunNone }), tr: inside, wantErr: "Run None has no assets."},
		{name: "a templated asset outside the run names the variable and value", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.AssetRid, qm.TemplateSources = testRunA, otherAsset, templateSources{AssetRid: "$asset"}
		}), tr: inside, wantErr: "Asset `$asset`, currently `" + otherAsset + "`, is not part of run Closed."},
		{name: "a run with several assets and one chosen", qm: with(func(qm *NominalQueryModel) { qm.RunRid, qm.AssetRid = testRunMulti, otherAsset }), tr: inside,
			wantAsset: otherAsset, wantRun: testRunMulti, wantRange: inside},
		{name: "a multi-value asset with one asset in the run", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.AssetRid, qm.TemplateSources = testRunA, "{"+otherAsset+","+testAssetA+"}", templateSources{AssetRid: "$asset"}
		}), tr: inside, wantAsset: testAssetA, wantRun: testRunA, wantRange: inside},
		{name: "a multi-value asset in regex format with one asset in the run", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.AssetRid = testRunA, `(ri\.scout\.main\.asset\.other|ri\.scout\.main\.asset\.a)`
		}), tr: inside, wantAsset: testAssetA, wantRun: testRunA, wantRange: inside},
		{name: "a multi-value asset with no asset in the run", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.AssetRid, qm.TemplateSources = testRunA, "{"+otherAsset+",ri.scout.main.asset.b}", templateSources{AssetRid: "$asset"}
		}), tr: inside, wantErr: "Asset `$asset`, currently `{" + otherAsset + ",ri.scout.main.asset.b}`, is not part of run Closed."},
		{name: "a multi-value asset with several assets in the run", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.AssetRid, qm.TemplateSources = testRunMulti, "{"+testAssetA+","+otherAsset+"}", templateSources{AssetRid: "$asset"}
		}), tr: inside, wantErr: "Asset `$asset` has 2 values in run Multi. The Asset field needs one asset."},
		{name: "a multi-value asset without its source with several assets in the run", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.AssetRid = testRunMulti, "{"+testAssetA+","+otherAsset+"}"
		}), tr: inside, wantErr: "Asset has 2 values in run Multi. The Asset field needs one asset."},
		{name: "a typed asset row that contradicts the run's asset", qm: with(func(qm *NominalQueryModel) {
			qm.RunRid, qm.TagFilters = testRunA, []TagFilter{{"ASSET_RID", "=", []string{otherAsset}}}
		}), tr: inside, wantMiss: `No data for channel "c" in data scope "s" with the tag filters ASSET_RID = ` + otherAsset + `. Check the filters, the data scope and the time range.`},
		{name: "an asset without a run reads the asset", qm: with(func(qm *NominalQueryModel) { qm.AssetRid = testAssetA }), tr: before,
			wantAsset: testAssetA, wantRange: before},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := backend.DataQuery{RefID: "A", JSON: mustMarshal(tt.qm), TimeRange: tt.tr, MaxDataPoints: 100}
			prepared, response := prepareOne(newTestQueryExecution(ds, nil), q)
			switch {
			case tt.wantErr != "":
				if response == nil || response.Error == nil || !strings.Contains(response.Error.Error(), tt.wantErr) {
					t.Fatalf("response = %+v, want error containing %q", response, tt.wantErr)
				}
				if response.ErrorSource != backend.ErrorSourceDownstream {
					t.Errorf("source = %v, want downstream", response.ErrorSource)
				}
			case tt.wantAsset == "":
				if response == nil || response.Error != nil || len(response.Frames) != 1 {
					t.Fatalf("response = %+v, want one frame", response)
				}
				frame := response.Frames[0]
				if isLog := tt.qm.ChannelDataType == ChannelDataTypeLog; isLog != (frame.Meta != nil && frame.Meta.Type == data.FrameTypeLogLines) || (!isLog && len(frame.Fields) != 0) {
					t.Errorf("frame = %+v, want a log frame for a log query and a fieldless one otherwise", frame)
				}
				wantWindow := ""
				if tt.qm.ChannelDataType != ChannelDataTypeLog {
					missed := ""
					if tt.tr == before {
						missed = `"missed":true,`
					}
					wantWindow = `{"runWindow":{"endMs":1700000100000,` + missed + `"rid":"` + testRunA + `","startMs":1700000000250,"title":"Closed"}}`
				}
				gotWindow := ""
				if frame.Meta != nil && frame.Meta.Custom != nil {
					gotWindow = string(mustMarshal(frame.Meta.Custom))
				}
				if gotWindow != wantWindow {
					t.Errorf("frame custom metadata = %s, want %s", gotWindow, wantWindow)
				}
				notices := []string{}
				if frame.Meta != nil {
					for _, n := range frame.Meta.Notices {
						notices = append(notices, n.Text)
					}
				}
				want := []string{}
				if tt.wantMiss != "" {
					want = append(want, tt.wantMiss)
				}
				if !slices.Equal(notices, want) {
					t.Errorf("notices = %v, want %v", notices, want)
				}
			default:
				if response != nil {
					t.Fatalf("unexpected response: %+v", response)
				}
				if prepared.Kind != preparedQueryBatchable || prepared.Model.AssetRid != tt.wantAsset {
					t.Errorf("kind %d, asset %q; want batchable on %q", prepared.Kind, prepared.Model.AssetRid, tt.wantAsset)
				}
				if got := prepared.Model.Run; (got == nil) != (tt.wantRun == "") || got != nil && got.Rid != tt.wantRun {
					t.Errorf("run = %+v, want %q", got, tt.wantRun)
				}
				for name, got := range map[string]backend.TimeRange{"query range": prepared.Query.TimeRange, "model range": prepared.Model.Range} {
					if !got.From.Equal(tt.wantRange.From) || !got.To.Equal(tt.wantRange.To) {
						t.Errorf("%s = %v to %v, want %v to %v", name, got.From, got.To, tt.wantRange.From, tt.wantRange.To)
					}
				}
			}
		})
	}
}

// An alert rule made from a panel keeps the panel's variable names after an edit removes the RIDs they named.
func TestPrepareQueryIgnoresTemplateSourcesForAlerts(t *testing.T) {
	q := backend.DataQuery{
		RefID:         "A",
		JSON:          []byte(`{"assetRid":"ri.scout.main.asset.1","channel":"c","dataScopeName":"s","channelDataType":"numeric","templateSources":{"datasetRid":"$dataset","runRid":"$run"}}`),
		MaxDataPoints: 100,
	}
	for _, fromAlert := range []bool{false, true} {
		e := newTestQueryExecution(withCatalog(&Datasource{}), nil)
		e.fromAlert = fromAlert
		_, response := prepareOne(e, q)
		if failed := response != nil; failed == fromAlert {
			t.Errorf("fromAlert=%v: response = %+v", fromAlert, response)
		}
	}
}

func TestPrepareQueryRunLookupFailureKeepsStatus(t *testing.T) {
	ds := &Datasource{runService: failingRunService{}, runCache: newTTLCache[*runItem](runCacheTTL)}
	qm := NominalQueryModel{RunRid: testRunA, Channel: "c", DataScopeName: "s", ChannelDataType: ChannelDataTypeNumeric}
	q := backend.DataQuery{RefID: "A", JSON: mustMarshal(qm), MaxDataPoints: 100}
	_, response := prepareOne(newTestQueryExecution(ds, nil), q)
	if response == nil || response.Status != backend.StatusBadGateway || response.ErrorSource != backend.ErrorSourceDownstream || response.Error == nil || response.Error.Error() != "Failed to load run: down" {
		t.Fatalf("response = %+v, want 502 downstream with %q", response, "Failed to load run: down")
	}
}
