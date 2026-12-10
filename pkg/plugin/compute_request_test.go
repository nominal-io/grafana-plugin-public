package plugin

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	"github.com/palantir/pkg/uuid"
)

// The compute request's Conjure unions have unexported arms, so these helpers read
// them through the generated Accept visitors.

// seriesKind reports which arm of the Series union is set ("numeric", "enum", "log", ...).
func seriesKind(t *testing.T, s computeapi1.Series) string {
	t.Helper()
	var kind string
	err := s.AcceptFuncs(
		func(computeapi.Reference) error { kind = "raw"; return nil },
		func(computeapi1.EnumSeries) error { kind = "enum"; return nil },
		func(computeapi1.NumericSeries) error { kind = "numeric"; return nil },
		func(computeapi1.LogSeries) error { kind = "log"; return nil },
		func(computeapi1.ArraySeries) error { kind = "array"; return nil },
		func(computeapi1.StructSeries) error { kind = "struct"; return nil },
		func(computeapi.Reference) error { kind = "video"; return nil },
		func(string) error { return fmt.Errorf("unknown series type") },
	)
	if err != nil {
		t.Fatalf("inspecting series kind: %v", err)
	}
	return kind
}

// summarizationPageInfo returns the page info when the strategy is a page strategy.
func summarizationPageInfo(t *testing.T, strategy computeapi.SummarizationStrategy) (page computeapi.PageInfo, isPage bool) {
	t.Helper()
	err := strategy.AcceptFuncs(
		func(computeapi.DecimateStrategy) error { return nil },
		func(computeapi.LttbStrategy) error { return nil },
		func(p computeapi.PageStrategy) error {
			return p.AcceptFuncs(
				func(info computeapi.PageInfo) error { page, isPage = info, true; return nil },
				func(string) error { return fmt.Errorf("unknown page strategy type") },
			)
		},
		func(computeapi.TruncateStrategy) error { return nil },
		func(string) error { return fmt.Errorf("unknown summarization strategy type") },
	)
	if err != nil {
		t.Fatalf("inspecting page info: %v", err)
	}
	return page, isPage
}

func isArrowFormat(format *computeapi.OutputFormat, want computeapi.OutputFormat_Value) bool {
	return format != nil && format.Value() == want
}

// summarizeSeriesFromNode unwraps a ComputableNode to the SummarizeSeries it carries,
// so integration tests holding only the request Node can assert on the planned series
// kind and output format through the same typed inspectors as the unit tests.
func summarizeSeriesFromNode(t *testing.T, node computeapi1.ComputableNode) computeapi1.SummarizeSeries {
	t.Helper()
	var series computeapi1.SummarizeSeries
	err := node.AcceptFuncs(
		func(computeapi1.SummarizeRanges) error { return fmt.Errorf("expected series node, got ranges") },
		func(s computeapi1.SummarizeSeries) error { series = s; return nil },
		func(computeapi1.SelectValue) error { return fmt.Errorf("expected series node, got value") },
		func(computeapi1.SummarizeCartesian) error { return fmt.Errorf("expected series node, got cartesian") },
		func(computeapi1.SummarizeCartesian3d) error {
			return fmt.Errorf("expected series node, got cartesian3d")
		},
		func(computeapi1.FrequencyDomain) error { return fmt.Errorf("expected series node, got frequency") },
		func(computeapi1.FrequencyDomainV2) error { return fmt.Errorf("expected series node, got frequencyV2") },
		func(computeapi1.Spectrogram) error { return fmt.Errorf("expected series node, got spectrogram") },
		func(computeapi1.Histogram) error { return fmt.Errorf("expected series node, got histogram") },
		func(computeapi1.CurveFitV2) error { return fmt.Errorf("expected series node, got curveV2") },
		func(computeapi1.CurveFit) error { return fmt.Errorf("expected series node, got curve") },
		func(computeapi1.SummarizeMultivariate) error {
			return fmt.Errorf("expected series node, got multivariate")
		},
		func(string) error { return fmt.Errorf("unknown computable node type") },
	)
	if err != nil {
		t.Fatalf("inspecting computable node: %v", err)
	}
	return series
}

func TestResolvePointBudget(t *testing.T) {
	tests := []struct {
		name            string
		channelDataType string
		maxDataPoints   int64
		wantCount       int
		wantNotice      bool
	}{
		{"maxDataPoints is the point count", ChannelDataTypeNumeric, 2000, 2000, false},
		{"maxDataPoints at the API limit is not capped", ChannelDataTypeNumeric, 10000, 10000, false},
		{"maxDataPoints above the API limit is capped with a notice", ChannelDataTypeNumeric, 43200, 10000, true},
		{"unset maxDataPoints falls back to the default", ChannelDataTypeNumeric, 0, 1000, false},
		{"string channels use the same rules", ChannelDataTypeString, 43200, 10000, true},
		{"log channels get no budget", ChannelDataTypeLog, 43200, 0, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := resolvePointBudget(tt.channelDataType, tt.maxDataPoints)
			if got.Count != tt.wantCount {
				t.Errorf("Count = %d, want %d", got.Count, tt.wantCount)
			}
			if (got.Notice != "") != tt.wantNotice {
				t.Errorf("Notice = %q, want notice %v", got.Notice, tt.wantNotice)
			}
		})
	}
}

func TestNumericOutputFields(t *testing.T) {
	tests := []struct {
		name    string
		in      []string
		want    []computeapi.NumericOutputField_Value
		wantNil bool
	}{
		{
			name: "preserves aggregation order",
			in:   []string{AggMean, AggMin, AggMax, AggCount, AggVariance, AggFirstPoint, AggLastPoint},
			want: []computeapi.NumericOutputField_Value{
				computeapi.NumericOutputField_MEAN,
				computeapi.NumericOutputField_MIN,
				computeapi.NumericOutputField_MAX,
				computeapi.NumericOutputField_COUNT,
				computeapi.NumericOutputField_VARIANCE,
				computeapi.NumericOutputField_FIRST_POINT,
				computeapi.NumericOutputField_LAST_POINT,
			},
		},
		{
			name:    "returns nil slice for nil aggregations",
			in:      nil,
			want:    nil,
			wantNil: true,
		},
		{
			name:    "returns nil slice for empty aggregations",
			in:      []string{},
			want:    nil,
			wantNil: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := numericOutputFields(tt.in)
			if tt.wantNil && got != nil {
				t.Fatalf("numericOutputFields returned non-nil empty slice, want nil")
			}
			if len(got) != len(tt.want) {
				t.Fatalf("len(numericOutputFields) = %d, want %d; got %v", len(got), len(tt.want), got)
			}
			for i := range got {
				if got[i].Value() != tt.want[i] {
					t.Errorf("field[%d] = %s, want %s", i, got[i].Value(), tt.want[i])
				}
			}
		})
	}
}

func TestAlignedBucketRange(t *testing.T) {
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name     string
		from, to time.Time
		n        int
	}{
		{"unaligned 10 minutes", base.Add(3500 * time.Millisecond), base.Add(603500 * time.Millisecond), 60},
		{"quarter second", base.Add(7), base.Add(250*time.Millisecond + 7), 1000},
		{"two buckets", base.Add(time.Second), base.Add(time.Minute), 2},
		{"range end on the grid", base, base.Add(time.Minute), 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			aligned, ok := alignedBucketRange(backend.TimeRange{From: tt.from, To: tt.to}, tt.n)
			start, end, n := aligned.From.UnixNano(), aligned.To.UnixNano(), int64(tt.n)
			width := (end - start) / n
			if !ok || (end-start)%n != 0 || start%width != 0 {
				t.Fatalf("grid not exact: ok=%v start=%d end=%d n=%d", ok, start, end, n)
			}
			from, to := tt.from.UnixNano(), tt.to.UnixNano()
			if start > from || start+width <= from {
				t.Errorf("first bucket [%d, %d) does not contain from %d", start, start+width, from)
			}
			if end < to || (to-start)%width == 0 {
				t.Errorf("to %d is not strictly inside a bucket: start=%d end=%d width=%d", to, start, end, width)
			}
		})
	}

	epoch := time.Unix(0, 0)
	year := func(y int) time.Time { return time.Date(y, 1, 1, 0, 0, 0, 0, time.UTC) }
	unchanged := []struct {
		name     string
		from, to time.Time
		n        int
	}{
		{"zero buckets", base.Add(time.Second), base.Add(time.Minute), 0},
		{"one bucket", base.Add(time.Second), base.Add(time.Minute), 1},
		{"reversed range", base.Add(time.Minute), base, 10},
		{"range ends at the epoch", epoch.Add(-time.Hour), epoch, 1000},
		{"aligned end past int64 nanoseconds", epoch, year(2200), 2},
		{"range longer than int64 nanoseconds", year(1700), year(2200), 1000},
	}
	for _, tt := range unchanged {
		t.Run(tt.name, func(t *testing.T) {
			tr := backend.TimeRange{From: tt.from, To: tt.to}
			if got, ok := alignedBucketRange(tr, tt.n); ok || got != tr {
				t.Errorf("got %v ok=%v, want the range unchanged", got, ok)
			}
		})
	}
}

func TestBuildComputeRequestAlignsBucketedRequests(t *testing.T) {
	tr := backend.TimeRange{
		From: time.Date(2026, 11, 1, 0, 0, 3, 500_000_000, time.UTC),
		To:   time.Date(2026, 11, 1, 1, 0, 0, 0, time.UTC),
	}
	numeric := NominalQueryModel{ChannelDataType: ChannelDataTypeNumeric, Aggregations: []string{AggMean}, Points: pointBudget{Count: 100}}
	enum := NominalQueryModel{ChannelDataType: ChannelDataTypeString, Points: pointBudget{Count: 100}}
	structField := func(fieldType string) NominalQueryModel {
		return NominalQueryModel{ChannelDataType: ChannelDataTypeStruct, StructFieldPath: "a.b", StructFieldType: fieldType, Aggregations: []string{AggMean}, Points: pointBudget{Count: 100}}
	}
	tests := []struct {
		name        string
		qm          NominalQueryModel
		fromAlert   bool
		wantAligned bool
		wantFilter  string // "range" filters to the panel range, "end" only stops before the request end
	}{
		{"numeric buckets", numeric, false, true, "end"},
		{"numeric buckets from an alert", numeric, true, true, "range"},
		{"enum buckets", enum, false, true, "end"},
		{"enum buckets from an alert", enum, true, true, "range"},
		{"numeric struct field buckets", structField(""), false, true, "end"},
		{"string struct field buckets from an alert", structField(ChannelDataTypeString), true, true, "range"},
		{"double array element buckets", NominalQueryModel{ChannelDataType: ChannelDataTypeDoubleArray, Aggregations: []string{AggMean}, Points: pointBudget{Count: 100}}, false, true, "end"},
		{"string array element buckets", NominalQueryModel{ChannelDataType: ChannelDataTypeStringArray, Points: pointBudget{Count: 100}}, false, true, "end"},
		{"enum with one point", NominalQueryModel{ChannelDataType: ChannelDataTypeString, Points: pointBudget{Count: 1}}, false, false, ""},
		{"LTTB", NominalQueryModel{ChannelDataType: ChannelDataTypeNumeric, Aggregations: []string{AggLTTB}, Points: pointBudget{Count: 100}}, false, false, ""},
	}
	asTime := func(ts api.Timestamp) time.Time { return time.Unix(int64(ts.Seconds), int64(ts.Nanos)) }
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qe := newTestQueryExecution(withCatalog(&Datasource{}), nil)
			qe.fromAlert = tt.fromAlert
			req := qe.buildComputeRequest(tt.qm, tr)
			start, end := asTime(req.Start), asTime(req.End)
			raw, err := json.Marshal(req.Node)
			if err != nil {
				t.Fatal(err)
			}
			type rangeFilter = *struct {
				StartTime *struct{ Literal api.Timestamp }
				EndTime   struct{ Literal api.Timestamp }
			}
			var node struct {
				Series struct {
					Input struct {
						Numeric struct{ TimeRangeFilter rangeFilter }
						Enum    struct{ TimeRangeFilter rangeFilter }
					}
				}
			}
			if err := json.Unmarshal(raw, &node); err != nil {
				t.Fatal(err)
			}
			filter := node.Series.Input.Numeric.TimeRangeFilter
			if filter == nil {
				filter = node.Series.Input.Enum.TimeRangeFilter
			}

			if !tt.wantAligned {
				if !start.Equal(tr.From) || !end.Equal(tr.To) || filter != nil {
					t.Errorf("request [%v, %v], filter %v; want the panel range and no filter", start, end, filter)
				}
				return
			}
			if start.Equal(tr.From) {
				t.Fatalf("start = %v, want an aligned start", start)
			}
			if (filter != nil) != (tt.wantFilter != "") {
				t.Fatalf("filter = %+v, want %q", filter, tt.wantFilter)
			}
			if filter != nil {
				filterEnd := asTime(filter.EndTime.Literal)
				if tt.wantFilter == "range" {
					if filter.StartTime == nil || !asTime(filter.StartTime.Literal).Equal(tr.From) || !filterEnd.Equal(tr.To) {
						t.Errorf("filter = %+v, want the panel range [%v, %v]", filter, tr.From, tr.To)
					}
				} else if filter.StartTime != nil || !filterEnd.Equal(end.Add(-1)) {
					// A sample exactly at the inclusive request end would add a bucket.
					t.Errorf("filter = %+v, want only an end 1 ns before the request end %v", filter, end)
				}
			}
			if got := *summarizeSeriesFromNode(t, req.Node).Buckets; got != tt.qm.Points.Count {
				t.Errorf("buckets = %d, want %d", got, tt.qm.Points.Count)
			}
		})
	}
}

// seriesPlanFor builds a plan with an empty time range, which no plan aligns.
func seriesPlanFor(qe *NominalQueryExecution, qm NominalQueryModel) computeapi1.SummarizeSeries {
	plan, _ := qe.buildSeriesPlan(qm, backend.TimeRange{})
	return plan
}

// jsonValue returns v as encoding/json decodes its JSON into an any, so values compare by content.
func jsonValue(t *testing.T, v any) any {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// Dataset JSON builders shared by the tests that check the dataset a query selects.
func tagSet(op, key string, values ...string) string {
	items := make([]string, len(values))
	for i, v := range values {
		items[i] = `{"type":"literal","literal":"` + v + `"}`
	}
	return `{"type":"` + op + `","` + op + `":{"key":{"type":"literal","literal":"` + key + `"},
		"values":{"type":"literal","literal":[` + strings.Join(items, ",") + `]}}}`
}

func filteredDataset(input, predicate string) string {
	return `{"type":"filter","filter":{"input":` + input + `,"predicate":` + predicate + `}}`
}

func andPredicate(left, right string) string {
	return `{"type":"and","and":{"left":` + left + `,"right":` + right + `}}`
}

func TestBuildSeriesPlanMatchesRequestShape(t *testing.T) {
	qe := newTestQueryExecution(withCatalog(&Datasource{}), nil)
	savedDataset := `{"type":"saved","saved":{"rid":{"type":"literal","literal":"ri.catalog.main.dataset.test"}}}`
	assetInput := `{"type":"asset","asset":{"rid":{"type":"literal","literal":"ri.nominal.asset.test"}}}`
	assetDataset := filteredDataset(assetInput, tagSet("in", "DATA_SCOPE", "alpha"))
	selectTags := func(arm, channel, dataset string, keys ...string) string {
		literals := make([]string, len(keys))
		for i, key := range keys {
			literals[i] = `{"type":"literal","literal":"` + key + `"}`
		}
		return `{"type":"selectTags","selectTags":{"input":{"type":"` + arm + `","` + arm + `":{
			"name":{"type":"literal","literal":"` + channel + `"},"dataset":` + dataset + `}},"tagKeys":[` + strings.Join(literals, ",") + `]}}`
	}

	numericPath := []string{"input", "numeric", "timeShift", "input"}
	tests := []struct {
		name         string
		channel      string
		dataType     string
		aggregations []string
		// path walks from the plan root to the selectTags node; each key other than
		// "input" is also the type of the union node it descends through.
		path       []string
		want       string
		datasetRid string
		tagFilters []TagFilter
		splitBy    []string
	}{
		{"numeric bucketed", "temp", ChannelDataTypeNumeric, nil, []string{"input", "numeric", "timeShift", "input"}, selectTags("selectNumeric", "temp", assetDataset), "", nil, nil},
		{"numeric LTTB", "temp", ChannelDataTypeNumeric, []string{AggLTTB}, []string{"input", "numeric"}, selectTags("selectNumeric", "temp", assetDataset), "", nil, nil},
		{"string", "mode", ChannelDataTypeString, nil, []string{"input", "enum", "timeShift", "input"}, selectTags("selectEnum", "mode", assetDataset), "", nil, nil},
		{"log", "events", ChannelDataTypeLog, nil, []string{"input", "log"}, selectTags("selectLogs", "events", assetDataset), "", nil, nil},
		{"dataset", "temp", ChannelDataTypeNumeric, nil, []string{"input", "numeric", "timeShift", "input"}, selectTags("selectNumeric", "temp", savedDataset), "ri.catalog.main.dataset.test", nil, nil},
		{"asset with two tag rows", "temp", ChannelDataTypeNumeric, nil, numericPath, selectTags("selectNumeric", "temp",
			filteredDataset(assetInput, andPredicate(tagSet("in", "DATA_SCOPE", "alpha"), andPredicate(tagSet("in", "site", "a", "b"), tagSet("notIn", "unit", "x"))))), "",
			[]TagFilter{{"site", "=", []string{"a", "b", "a"}}, {"unit", "!=", []string{"x"}}}, nil},
		{"asset with one tag row", "temp", ChannelDataTypeNumeric, nil, numericPath, selectTags("selectNumeric", "temp",
			filteredDataset(assetInput, andPredicate(tagSet("in", "DATA_SCOPE", "alpha"), tagSet("in", "elevation_m", "15.0")))), "",
			[]TagFilter{{"elevation_m", "=", []string{"15.0"}}}, nil},
		{"dataset with a not-in row", "temp", ChannelDataTypeNumeric, nil, numericPath, selectTags("selectNumeric", "temp",
			filteredDataset(savedDataset, tagSet("notIn", "site", "a"))), "ri.catalog.main.dataset.test",
			[]TagFilter{{"site", "!=", []string{"a"}}}, nil},
		{"log with tag rows leaves the dataset unfiltered", "events", ChannelDataTypeLog, nil, []string{"input", "log", "filter", "input"}, selectTags("selectLogs", "events", assetDataset), "",
			[]TagFilter{{"site", "=", []string{"a"}}}, nil},
		{"numeric bucketed split by tags, repeats dropped", "temp", ChannelDataTypeNumeric, nil, numericPath, selectTags("selectNumeric", "temp", assetDataset, "site", "unit"), "", nil, []string{"site", "unit", "site"}},
		{"numeric LTTB split by tags", "temp", ChannelDataTypeNumeric, []string{AggLTTB}, []string{"input", "numeric"}, selectTags("selectNumeric", "temp", assetDataset, "site"), "", nil, []string{"site"}},
		{"string split by tags", "mode", ChannelDataTypeString, nil, []string{"input", "enum", "timeShift", "input"}, selectTags("selectEnum", "mode", assetDataset, "site"), "", nil, []string{"site"}},
		{"log ignores split keys", "events", ChannelDataTypeLog, nil, []string{"input", "log"}, selectTags("selectLogs", "events", assetDataset), "", nil, []string{"site"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qm := NominalQueryModel{AssetRid: "ri.nominal.asset.test", Channel: tt.channel, ChannelDataType: tt.dataType, Aggregations: tt.aggregations, DataScopeName: "alpha", DatasetRid: tt.datasetRid, TagFilters: tt.tagFilters, SplitByTags: tt.splitBy}

			node := jsonValue(t, seriesPlanFor(qe, qm))
			for _, key := range tt.path {
				m, _ := node.(map[string]any)
				if key != "input" && m["type"] != key {
					t.Fatalf("expected %q node, got %v", key, m["type"])
				}
				node = m[key]
			}
			if !reflect.DeepEqual(node, jsonValue(t, json.RawMessage(tt.want))) {
				got, _ := json.Marshal(node)
				t.Errorf("series node mismatch\n got: %s\nwant: %s", got, tt.want)
			}
		})
	}
}

func TestLogFilterOperator(t *testing.T) {
	arg := func(key, regex string) string {
		raw, _ := json.Marshal(regex)
		return `{"type":"arg","arg":{"key":{"type":"literal","literal":"` + key + `"},"operator":{"regex":` + string(raw) + `}}}`
	}
	not := func(op string) string { return `{"type":"not","not":` + op + `}` }
	token := `{"type":"exactMatchCaseInsensitiveFilter","exactMatchCaseInsensitiveFilter":{"token":"boom"}}`
	regexSearch := `{"type":"regexFilter","regexFilter":{"regex":"(?i)boo+m"}}`
	site := func(op string, values ...string) TagFilter { return TagFilter{"site", op, values} }

	tests := []struct {
		name       string
		rows       []TagFilter
		search     string
		mode       string
		wantFilter string
	}{
		{"nothing to filter", nil, "", "", "null"},
		{"mode without search", nil, "", "regex", "null"},
		{"in", []TagFilter{site("=", "a", "b")}, "", "", arg("site", `^(?:a|b)$`)},
		{"not in", []TagFilter{site("!=", "a")}, "", "", not(arg("site", `^(?:a)$`))},
		{"in with no values matches nothing", []TagFilter{site("=")}, "", "", arg("site", `[^\s\S]`)},
		{"regex", []TagFilter{site("=~", "a.*")}, "", "", arg("site", `a.*`)},
		{"not regex", []TagFilter{site("!~", "a.*")}, "", "", not(arg("site", `a.*`))},
		{"in escapes metacharacters", []TagFilter{site("=", "a.b", "c|d", "(e")}, "", "", arg("site", `^(?:a\.b|c\|d|\(e)$`)},
		{"contains search", nil, "boom", "", token},
		{"contains is the default for unknown modes", nil, "boom", "other", token},
		{"regex search", nil, "(?i)boo+m", "regex", regexSearch},
		{"rows and search", []TagFilter{site("=", "a"), site("!~", "b")}, "boom", "contains",
			`{"type":"and","and":[` + arg("site", `^(?:a)$`) + `,` + not(arg("site", `b`)) + `,` + token + `]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := jsonValue(t, logFilterOperator(NominalQueryModel{TagFilters: tt.rows, LogSearch: tt.search, LogSearchMode: tt.mode}))
			if !reflect.DeepEqual(got, jsonValue(t, json.RawMessage(tt.wantFilter))) {
				t.Errorf("operator mismatch\n got: %v\nwant: %s", got, tt.wantFilter)
			}
		})
	}
}

func TestBuildSeriesPlanUsesResolvedPointCount(t *testing.T) {
	qe := newTestQueryExecution(withCatalog(&Datasource{}), nil)
	for _, channelDataType := range []string{ChannelDataTypeNumeric, ChannelDataTypeString} {
		t.Run(channelDataType, func(t *testing.T) {
			qm := NominalQueryModel{
				AssetRid:        "ri.nominal.asset.test",
				Channel:         "temperature",
				DataScopeName:   "default",
				ChannelDataType: channelDataType,
				Points:          pointBudget{Count: 750},
			}
			plan := seriesPlanFor(qe, qm)
			if plan.Buckets == nil || *plan.Buckets != 750 {
				t.Errorf("buckets = %v, want 750", plan.Buckets)
			}
		})
	}
}

func TestBuildSeriesPlanArrowFormat(t *testing.T) {
	ds := withCatalog(&Datasource{})
	qe := newTestQueryExecution(ds, nil)

	t.Run("numeric path sets ARROW_V4 and NumericOutputFields", func(t *testing.T) {
		qm := NominalQueryModel{
			AssetRid:        "ri.nominal.asset.123",
			Channel:         "temperature",
			ChannelDataType: ChannelDataTypeNumeric,
			DataScopeName:   "default",
			Points:          pointBudget{Count: 1000},
			Aggregations:    []string{AggMean},
		}
		plan := seriesPlanFor(qe, qm)

		if !isArrowFormat(plan.OutputFormat, computeapi.OutputFormat_ARROW_V4) {
			t.Errorf("outputFormat = %v, want ARROW_V4", plan.OutputFormat)
		}
		if plan.NumericOutputFields == nil || len(*plan.NumericOutputFields) == 0 {
			t.Errorf("expected numericOutputFields to be set, got %v", plan.NumericOutputFields)
		}
	})

	t.Run("empty ChannelDataType gets Arrow format", func(t *testing.T) {
		qm := NominalQueryModel{
			AssetRid:      "ri.nominal.asset.123",
			Channel:       "temperature",
			DataScopeName: "default",
			Points:        pointBudget{Count: 1000},
			Aggregations:  []string{AggMean},
		}
		if plan := seriesPlanFor(qe, qm); !isArrowFormat(plan.OutputFormat, computeapi.OutputFormat_ARROW_V4) {
			t.Errorf("outputFormat = %v, want ARROW_V4 for default numeric path", plan.OutputFormat)
		}
	})

	t.Run("string ChannelDataType gets Arrow format without numeric fields", func(t *testing.T) {
		qm := NominalQueryModel{
			AssetRid:        "ri.nominal.asset.123",
			Channel:         "status",
			ChannelDataType: ChannelDataTypeString,
			DataScopeName:   "default",
			Points:          pointBudget{Count: 1000},
		}
		plan := seriesPlanFor(qe, qm)

		if !isArrowFormat(plan.OutputFormat, computeapi.OutputFormat_ARROW_V4) {
			t.Errorf("outputFormat = %v, want ARROW_V4", plan.OutputFormat)
		}
		if plan.NumericOutputFields != nil {
			t.Errorf("numericOutputFields = %v, want nil for enum path", plan.NumericOutputFields)
		}
	})
}

// A struct channel query reads one field, as a numeric or a string series, through the same
// summarization as a numeric or string channel.
func TestBuildSeriesPlanReadsStructField(t *testing.T) {
	qe := newTestQueryExecution(withCatalog(&Datasource{}), nil)
	dataset := `{"type":"saved","saved":{"rid":{"type":"literal","literal":"ri.catalog.main.dataset.test"}}}`
	field := `{"type":"extractFromStruct","extractFromStruct":{"input":{"type":"selectStruct","selectStruct":{
		"name":{"type":"literal","literal":"pose"},"dataset":` + dataset + `}},"fieldPath":[{"type":"literal","literal":"meta.span.max"}]}}`
	tests := []struct {
		name         string
		fieldType    string
		aggregations []string
		splitBy      []string
		// path walks from the plan root to the selectTags node, as in TestBuildSeriesPlanMatchesRequestShape.
		path     []string
		wantKeys string
	}{
		{"numeric field, bucketed", "", nil, nil, []string{"input", "numeric", "timeShift", "input"}, `[]`},
		{"numeric field, LTTB", ChannelDataTypeNumeric, []string{AggLTTB}, nil, []string{"input", "numeric"}, `[]`},
		{"string field", ChannelDataTypeString, nil, nil, []string{"input", "enum", "timeShift", "input"}, `[]`},
		{"numeric field split by tags", "", nil, []string{"site"}, []string{"input", "numeric", "timeShift", "input"}, `[{"type":"literal","literal":"site"}]`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qm := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.test", Channel: "pose", ChannelDataType: ChannelDataTypeStruct,
				StructFieldPath: "meta.span.max", StructFieldType: tt.fieldType, Aggregations: tt.aggregations, SplitByTags: tt.splitBy}
			node := jsonValue(t, seriesPlanFor(qe, qm))
			for _, key := range tt.path {
				m, _ := node.(map[string]any)
				if key != "input" && m["type"] != key {
					t.Fatalf("expected %q node, got %v", key, m["type"])
				}
				node = m[key]
			}
			want := `{"type":"selectTags","selectTags":{"input":` + field + `,"tagKeys":` + tt.wantKeys + `}}`
			if !reflect.DeepEqual(node, jsonValue(t, json.RawMessage(want))) {
				got, _ := json.Marshal(node)
				t.Errorf("series node mismatch\n got: %s\nwant: %s", got, want)
			}
		})
	}
}

// An array channel query reads one element, as a numeric series from an array of numbers or a
// string series from an array of strings.
func TestBuildSeriesPlanReadsArrayElement(t *testing.T) {
	qe := newTestQueryExecution(withCatalog(&Datasource{}), nil)
	selected := `{"name":{"type":"literal","literal":"joints"},"dataset":{"type":"saved","saved":{"rid":{"type":"literal","literal":"ri.catalog.main.dataset.test"}}}}`
	element := func(arrayType string, index int) string {
		return fmt.Sprintf(`{"type":"select1dArrayIndex","select1dArrayIndex":{"input":{"type":"%s","%s":%s},"index":{"type":"literal","literal":%d}}}`,
			arrayType, arrayType, selected, index)
	}
	tests := []struct {
		name         string
		dataType     string
		index        string
		aggregations []string
		// path walks from the plan root to the selectTags node, as in TestBuildSeriesPlanMatchesRequestShape.
		path []string
		want string
	}{
		{"double array, bucketed", ChannelDataTypeDoubleArray, "3", nil, []string{"input", "numeric", "timeShift", "input"}, element("selectNumeric1dArray", 3)},
		{"double array, LTTB", ChannelDataTypeDoubleArray, "3", []string{AggLTTB}, []string{"input", "numeric"}, element("selectNumeric1dArray", 3)},
		{"double array, no index", ChannelDataTypeDoubleArray, "", nil, []string{"input", "numeric", "timeShift", "input"}, element("selectNumeric1dArray", 0)},
		{"string array", ChannelDataTypeStringArray, "1", nil, []string{"input", "enum", "timeShift", "input"}, element("selectEnum1dArray", 1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qm := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.test", Channel: "joints", ChannelDataType: tt.dataType,
				ArrayIndex: tt.index, Aggregations: tt.aggregations}
			node := jsonValue(t, seriesPlanFor(qe, qm))
			for _, key := range tt.path {
				m, _ := node.(map[string]any)
				if key != "input" && m["type"] != key {
					t.Fatalf("expected %q node, got %v", key, m["type"])
				}
				node = m[key]
			}
			want := `{"type":"selectTags","selectTags":{"input":` + tt.want + `,"tagKeys":[]}}`
			if !reflect.DeepEqual(node, jsonValue(t, json.RawMessage(want))) {
				got, _ := json.Marshal(node)
				t.Errorf("series node mismatch\n got: %s\nwant: %s", got, want)
			}
		})
	}
}

func TestBuildSeriesPlanLTTBUsesRawNumericPoints(t *testing.T) {
	qe := newTestQueryExecution(withCatalog(&Datasource{}), nil)
	qm := NominalQueryModel{
		AssetRid: "ri.nominal.asset.test", Channel: "temperature", DataScopeName: "default",
		ChannelDataType: ChannelDataTypeNumeric, Aggregations: []string{AggLTTB},
		Points: pointBudget{Count: 500},
	}
	plan := seriesPlanFor(qe, qm)
	if !isArrowFormat(plan.OutputFormat, computeapi.OutputFormat_ARROW_V4) {
		t.Fatalf("LTTB must request ARROW_V4: %+v", plan.OutputFormat)
	}
	if plan.Buckets != nil || plan.NumericOutputFields != nil {
		t.Fatalf("LTTB must not request buckets or output fields: %+v", plan)
	}
	if plan.SummarizationStrategy == nil {
		t.Fatal("LTTB strategy is missing")
	}
	points := 0
	err := plan.SummarizationStrategy.AcceptFuncs(
		func(computeapi.DecimateStrategy) error { return fmt.Errorf("unexpected decimate strategy") },
		func(strategy computeapi.LttbStrategy) error { points = strategy.MaxPointsPerGroup; return nil },
		func(computeapi.PageStrategy) error { return fmt.Errorf("unexpected page strategy") },
		func(computeapi.TruncateStrategy) error { return fmt.Errorf("unexpected truncate strategy") },
		func(kind string) error { return fmt.Errorf("unknown strategy %s", kind) },
	)
	if err != nil || points != 500 {
		t.Fatalf("LTTB strategy points = %d, error = %v; want 500", points, err)
	}
}

func TestBuildSeriesPlanLogPath(t *testing.T) {
	ds := withCatalog(&Datasource{})
	qe := newTestQueryExecution(ds, nil)

	qm := NominalQueryModel{
		AssetRid:        "ri.nominal.asset.123",
		Channel:         "app.logs",
		ChannelDataType: ChannelDataTypeLog,
		DataScopeName:   "default",
	}
	plan := seriesPlanFor(qe, qm)

	// Log path uses a page strategy, not buckets or Arrow output.
	if plan.OutputFormat != nil {
		t.Errorf("outputFormat = %v, want nil for log path", plan.OutputFormat)
	}
	if plan.NumericOutputFields != nil {
		t.Errorf("numericOutputFields = %v, want nil for log path", plan.NumericOutputFields)
	}
	if plan.Buckets != nil {
		t.Errorf("buckets = %d, want nil for log path", *plan.Buckets)
	}
	if plan.SummarizationStrategy == nil {
		t.Fatal("expected a summarization strategy for log path")
	}
	page, isPage := summarizationPageInfo(t, *plan.SummarizationStrategy)
	if !isPage {
		t.Error("expected a page strategy for log path")
	}
	if page.PageSize != -logPageSize || page.PageToken != nil {
		t.Errorf("page = %d with token %v, want %d without (newest-first)", page.PageSize, page.PageToken, -logPageSize)
	}
}

func TestBuildComputeRequestLogPage(t *testing.T) {
	from := time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)
	lineID := func(at time.Time) string {
		return strconv.FormatInt(at.UnixNano(), 10) + ":" + uuid.UUID{7}.String() + ":1f"
	}
	for _, tc := range []struct {
		name     string
		id       string
		newer    bool
		wantSize int
	}{
		{name: "forward from the start for newer lines", newer: true, wantSize: logPageSize},
		{name: "back from the end when the line is before the range", id: lineID(from.Add(-1)), wantSize: -logPageSize},
		{name: "forward from the start when the line is after the range", id: lineID(from.Add(2 * time.Minute)), newer: true, wantSize: logPageSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qe := newTestQueryExecution(withCatalog(&Datasource{}), nil)
			qm := NominalQueryModel{Channel: "app.logs", DataScopeName: "ds1", ChannelDataType: ChannelDataTypeLog, ScrollID: tc.id, ScrollNewer: tc.newer}
			req := qe.buildComputeRequest(qm, backend.TimeRange{From: from, To: from.Add(time.Minute)})
			page, _ := summarizationPageInfo(t, *summarizeSeriesFromNode(t, req.Node).SummarizationStrategy)
			if page.PageSize != tc.wantSize || page.PageToken != nil {
				t.Errorf("page = %d with token %v; want %d without a token", page.PageSize, page.PageToken, tc.wantSize)
			}
		})
	}
}

func TestTagFiltersContradictChecksOnlyAKnownAsset(t *testing.T) {
	assetRow := []TagFilter{{Key: "ASSET_RID", Operator: "=", Values: []string{"ri.nominal.main.asset.2"}}}
	tests := []struct {
		name     string
		assetRid string
		want     bool
	}{
		{"another asset", "ri.nominal.main.asset.1", true},
		{"no asset on the source", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qm := NominalQueryModel{AssetRid: tt.assetRid, DataScopeName: "ds1", TagFilters: assetRow}
			if got := qm.tagFiltersContradict(); got != tt.want {
				t.Errorf("tagFiltersContradict() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBuildDatasetForRuns(t *testing.T) {
	const asset, run = "ri.scout.main.asset.1", "ri.scout.main.run.1"
	runInput := `{"type":"run","run":{"rid":{"type":"literal","literal":"` + run + `"}}}`
	scope, assetRow, site := tagSet("in", "DATA_SCOPE", "alpha"), tagSet("in", "ASSET_RID", asset), tagSet("in", "site", "a")

	tests := []struct {
		name string
		qm   NominalQueryModel
		want string
	}{
		{"run and asset", NominalQueryModel{RunRid: run, AssetRid: asset}, filteredDataset(runInput, andPredicate(assetRow, scope))},
		{"run alone", NominalQueryModel{RunRid: run}, filteredDataset(runInput, scope)},
		{"run and asset with a tag row", NominalQueryModel{RunRid: run, AssetRid: asset, TagFilters: []TagFilter{{"site", "=", []string{"a"}}}},
			filteredDataset(runInput, andPredicate(assetRow, andPredicate(scope, site)))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.qm.DataScopeName = "alpha"
			if got := jsonValue(t, buildDataset(tt.qm)); !reflect.DeepEqual(got, jsonValue(t, json.RawMessage(tt.want))) {
				t.Errorf("dataset = %v, want %s", got, tt.want)
			}
		})
	}
}
