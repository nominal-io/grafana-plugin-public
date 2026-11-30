package plugin

import (
	"context"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/api/rids"
	datasourceapi "github.com/nominal-io/nominal-api-go/datasource/api"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	runapi "github.com/nominal-io/nominal-api-go/scout/run/api"
	"github.com/palantir/pkg/rid"
)

func TestPrepareQueryAppliesTemplateVariablesAndDefaultsAggregations(t *testing.T) {
	ds := withCatalog(&Datasource{})
	config := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
	query := backend.DataQuery{
		RefID: "A",
		JSON: mustMarshal(NominalQueryModel{
			AssetRid:      "${asset}",
			Channel:       "$channel",
			DataScopeName: "$scope",
			TemplateVariables: map[string]interface{}{
				"asset":   "ri.scout.main.asset.1",
				"channel": "temperature",
				"scope":   "default",
			},
		}),
	}

	prepared, prepErr := newTestQueryExecution(ds, config).prepareQuery(context.Background(), query)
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
	prepared, prepErr := newTestQueryExecution(withCatalog(&Datasource{}), config).prepareQuery(context.Background(), query)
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
			name: "connection test skips normal validation",
			model: NominalQueryModel{
				QueryType: "connectionTest",
			},
			wantPreparedQueryKind: preparedQueryConnectionTest,
		},
		{
			name: "legacy constant query is prepared as legacy",
			model: NominalQueryModel{
				Constant: 42,
			},
			wantAggregations:      []string{AggMean},
			wantPreparedQueryKind: preparedQueryLegacy,
		},
		{
			name: "templated dataset channel query is batchable without a data scope",
			model: NominalQueryModel{
				DatasetRid:        "${dataset}",
				Channel:           "temperature",
				TemplateVariables: map[string]interface{}{"dataset": "ri.catalog.main.dataset.1"},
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
			prepared, prepErr := newTestQueryExecution(ds, config).prepareQuery(context.Background(), query)

			if tt.wantErr != "" {
				if prepErr == nil {
					t.Fatalf("expected preparation error containing %q, got nil", tt.wantErr)
				}
				if !strings.Contains(prepErr.Error.Error(), tt.wantErr) {
					t.Fatalf("preparation error = %v, want containing %q", prepErr.Error, tt.wantErr)
				}
				if prepErr.Status != backend.StatusBadRequest {
					t.Errorf("status = %d, want %d", prepErr.Status, backend.StatusBadRequest)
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

func TestPrepareQueryInfersMissingChannelType(t *testing.T) {
	regexRow := []TagFilter{{"site", "=~", []string{"a.*"}}}
	tests := []struct {
		name       string
		channel    string
		saved      string
		seriesType api.SeriesDataType_Value
		tagFilters []TagFilter
		logSearch  string
		want       string
		wantErr    string
	}{
		{"string channel saved as numeric", "state", "numeric", api.SeriesDataType_STRING, nil, "", "string", ""},
		// Tag rules follow the inferred type, not the saved one.
		{"log channel saved as numeric accepts a regex row", "app.logs", "numeric", api.SeriesDataType_LOG, regexRow, "", "log", ""},
		{"numeric channel saved as log rejects a regex row", "temp", "log", api.SeriesDataType_DOUBLE, regexRow, "", "", "Channel `temp` is numeric in this source, but the query's filters were written for a log channel."},
		{"numeric channel saved as log rejects a message search", "temp", "log", api.SeriesDataType_DOUBLE, nil, "error", "", "Channel `temp` is numeric in this source, but the query's filters were written for a log channel."},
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

			seriesType := api.New_SeriesDataType(tt.seriesType)
			mockDS := &mockDatasourceService{
				searchChannelsResponse: datasourceapi.SearchChannelsResponse{
					Results: []datasourceapi.ChannelMetadata{
						{
							Name:       api.Channel(tt.channel),
							DataSource: rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1")),
							DataType:   &seriesType,
						},
					},
				},
			}
			ds := withCatalog(&Datasource{
				datasourceService:  mockDS,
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
					Aggregations:    []string{AggMean},
					TagFilters:      tt.tagFilters,
					LogSearch:       tt.logSearch,
				}),
			}

			prepared, prepErr := newTestQueryExecution(ds, config).prepareQuery(context.Background(), query)
			if tt.wantErr != "" {
				if prepErr == nil || !strings.Contains(prepErr.Error.Error(), tt.wantErr) {
					t.Fatalf("response = %v, want error containing %q", prepErr, tt.wantErr)
				}
				return
			}
			if prepErr != nil {
				t.Fatalf("unexpected preparation error: %v", prepErr.Error)
			}
			if prepared.Model.ChannelDataType != tt.want {
				t.Fatalf("ChannelDataType = %q, want %s", prepared.Model.ChannelDataType, tt.want)
			}
			if got := mockDS.searchChannelsCallCount(); got != 1 {
				t.Fatalf("expected one channel lookup, got %d", got)
			}
		})
	}
}

func TestApplyChannelMetadataPreservesOmittedFields(t *testing.T) {
	qm := NominalQueryModel{
		ChannelDataType: "numeric",
		ChannelUnit:     "Cel",
	}

	applyChannelMetadata(&qm, channelMetadataCacheEntry{unit: "psia"})
	if qm.ChannelDataType != "numeric" {
		t.Errorf("ChannelDataType = %q, want existing numeric type preserved", qm.ChannelDataType)
	}
	if qm.ChannelUnit != "psia" {
		t.Errorf("ChannelUnit = %q, want psia", qm.ChannelUnit)
	}

	applyChannelMetadata(&qm, channelMetadataCacheEntry{channelDataType: "string"})
	if qm.ChannelDataType != "string" {
		t.Errorf("ChannelDataType = %q, want string", qm.ChannelDataType)
	}
	if qm.ChannelUnit != "psia" {
		t.Errorf("ChannelUnit = %q, want existing psia unit preserved", qm.ChannelUnit)
	}
}

// Covers the SearchChannels result shapes inferChannelMetadata must handle:
// type + unit, nil unit, nil DataType + unit, and no name match.
func TestPrepareQueryInfersChannelUnit(t *testing.T) {
	const (
		assetRid      = "ri.scout.main.asset.unitprobe"
		dataSourceRid = "ri.scout.main.data-source.ds1"
	)
	setupServer := func(t *testing.T) *httptest.Server {
		dsRidRef := dataSourceRid
		return newTestAssetServer(t, map[string]SingleAssetResponse{
			assetRid: {
				Rid:   assetRid,
				Title: "Test Asset",
				DataScopes: []AssetDataScope{
					{DataScopeName: "default", DataSource: AssetDataSource{Type: "dataset", Dataset: &dsRidRef}},
				},
			},
		}, nil)
	}

	dsRid := rids.DataSourceRid(rid.MustNew("scout", "main", "data-source", "ds1"))
	numericType := api.New_SeriesDataType(api.SeriesDataType_DOUBLE)

	// Every case calls prepareQuery twice: the first call sets the model shape,
	// the second must hit the cache and make no SearchChannels call.
	tests := []struct {
		name           string
		queryChannel   string
		searchChannels []datasourceapi.ChannelMetadata
		wantUnit       string
		wantDataType   string // expected ChannelDataType on the prepared model
	}{
		{
			name:         "non-nil DataType + non-nil Unit: both populated, cache hit restores both",
			queryChannel: "engine_temp",
			searchChannels: []datasourceapi.ChannelMetadata{{
				Name:       api.Channel("engine_temp"),
				DataSource: dsRid,
				DataType:   &numericType,
				Unit:       &runapi.Unit{Symbol: "Cel"},
			}},
			wantUnit:     "Cel",
			wantDataType: "numeric",
		},
		{
			name:         "non-nil DataType + nil Unit: ChannelUnit stays empty",
			queryChannel: "engine_temp",
			searchChannels: []datasourceapi.ChannelMetadata{{
				Name:       api.Channel("engine_temp"),
				DataSource: dsRid,
				DataType:   &numericType,
				// Unit deliberately nil
			}},
			wantUnit:     "",
			wantDataType: "numeric",
		},
		{
			name:         "nil DataType + non-nil Unit: ChannelUnit still populated (cache-write ordering guard)",
			queryChannel: "engine_temp",
			searchChannels: []datasourceapi.ChannelMetadata{{
				Name:       api.Channel("engine_temp"),
				DataSource: dsRid,
				// DataType deliberately nil
				Unit: &runapi.Unit{Symbol: "psia"},
			}},
			// An empty inferred type must not short-circuit the unit write.
			wantUnit:     "psia",
			wantDataType: "numeric", // frontend-supplied type stands when ChannelMetadata.DataType is nil
		},
		{
			name:           "no name match: empty cache entry written, no re-search on second call",
			queryChannel:   "missing_channel",
			searchChannels: []datasourceapi.ChannelMetadata{}, // empty results
			wantUnit:       "",
			wantDataType:   "numeric", // unchanged from the frontend-supplied value
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := setupServer(t)
			defer server.Close()

			mockDS := &mockDatasourceService{
				searchChannelsResponse: datasourceapi.SearchChannelsResponse{Results: tt.searchChannels},
			}
			ds := withCatalog(&Datasource{datasourceService: mockDS, resourceHTTPClient: server.Client()})
			config := &models.PluginSettings{
				BaseUrl: server.URL,
				Secrets: &models.SecretPluginSettings{AuthToken: "test-key"},
			}
			query := backend.DataQuery{
				RefID: "A",
				JSON: mustMarshal(NominalQueryModel{
					AssetRid: assetRid, Channel: tt.queryChannel, DataScopeName: "default",
					ChannelDataType: "numeric", Aggregations: []string{AggMean},
				}),
			}

			prep1, err1 := newTestQueryExecution(ds, config).prepareQuery(context.Background(), query)
			if err1 != nil {
				t.Fatalf("first prepare: %v", err1.Error)
			}
			if prep1.Model.ChannelUnit != tt.wantUnit {
				t.Errorf("first call ChannelUnit = %q, want %q", prep1.Model.ChannelUnit, tt.wantUnit)
			}
			if prep1.Model.ChannelDataType != tt.wantDataType {
				t.Errorf("first call ChannelDataType = %q, want %q", prep1.Model.ChannelDataType, tt.wantDataType)
			}

			// Second call must hit the cache regardless of the first-call shape
			// (populated, type-only, unit-only, or empty miss).
			prep2, err2 := newTestQueryExecution(ds, config).prepareQuery(context.Background(), query)
			if err2 != nil {
				t.Fatalf("second prepare: %v", err2.Error)
			}
			if prep2.Model.ChannelUnit != tt.wantUnit {
				t.Errorf("cache-hit ChannelUnit = %q, want %q", prep2.Model.ChannelUnit, tt.wantUnit)
			}
			if got := mockDS.searchChannelsCallCount(); got != 1 {
				t.Errorf("expected 1 SearchChannels call (cache hit on second), got %d", got)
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
		{"both", NominalQueryModel{DatasetRid: dataset, AssetRid: asset, Channel: "c", DataScopeName: "s"}, "dataset or an asset, not both"},
		{"neither", NominalQueryModel{Channel: "c"}, "dataset/channel or asset/channel"},
		{"dataset without channel", NominalQueryModel{DatasetRid: dataset}, "dataset/channel or asset/channel"},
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

// An alert rule made from a panel keeps the panel's variable names after an edit removes the RIDs they named.
func TestPrepareQueryIgnoresTemplateSourcesForAlerts(t *testing.T) {
	q := backend.DataQuery{
		RefID:         "A",
		JSON:          []byte(`{"assetRid":"ri.scout.main.asset.1","channel":"c","dataScopeName":"s","channelDataType":"numeric","templateSources":{"datasetRid":"$dataset"}}`),
		MaxDataPoints: 100,
	}
	for _, fromAlert := range []bool{false, true} {
		e := newTestQueryExecution(withCatalog(&Datasource{}), nil)
		e.fromAlert = fromAlert
		_, response := e.prepareQuery(context.Background(), q)
		if failed := response != nil; failed == fromAlert {
			t.Errorf("fromAlert=%v: response = %+v", fromAlert, response)
		}
	}
}
