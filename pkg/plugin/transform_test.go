package plugin

import (
	"bytes"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	unitsapi "github.com/nominal-io/nominal-api-go/scout/units/api"
)

func TestEnumPlotTransformation(t *testing.T) {
	ds := withCatalog(&Datasource{})

	t.Run("renders one string value per bucket", func(t *testing.T) {
		result := createMockEnumComputeResult("on", "standby", "off", "on")
		qm := NominalQueryModel{
			Channel:  "status",
			AssetRid: "ri.nominal.asset.test",
		}

		resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
		if len(resp.Frames) != 1 {
			t.Fatalf("expected 1 frame, got %d", len(resp.Frames))
		}

		frame := resp.Frames[0]
		if len(frame.Fields) != 2 {
			t.Fatalf("expected 2 fields, got %d", len(frame.Fields))
		}

		valueField := frame.Fields[1]
		if valueField.Name != "value" {
			t.Errorf("expected field name 'value', got %q", valueField.Name)
		}

		if valueField.Len() != 4 {
			t.Fatalf("expected 4 values, got %d", valueField.Len())
		}
		expectedValues := []string{"on", "standby", "off", "on"}
		for i, expected := range expectedValues {
			actual, ok := valueField.At(i).(string)
			if !ok {
				t.Fatalf("value at index %d is not a string", i)
			}
			if actual != expected {
				t.Errorf("value at index %d: expected %q, got %q", i, expected, actual)
			}
		}
	})

}

func TestExtractionTruncatesToShortestInput(t *testing.T) {
	exec := newTestQueryExecution(&Datasource{}, nil)

	t.Run("paged log plot", func(t *testing.T) {
		result := createMockPagedLogResult(
			[]string{"only value"},
			[]map[string]string{{}},
			[]api.Timestamp{
				testTimestamp(1704067200),
				testTimestamp(1704067260),
			},
		)
		qm := NominalQueryModel{
			Channel:         "app.logs",
			AssetRid:        "ri.nominal.asset.test",
			ChannelDataType: "log",
		}

		resp := exec.transformBatchResult(result, qm)
		if len(resp.Frames) != 1 {
			t.Fatalf("expected 1 frame, got %d", len(resp.Frames))
		}
		bodyField := resp.Frames[0].Fields[1]
		if bodyField.Len() != 1 {
			t.Fatalf("expected 1 log entry after truncation, got %d", bodyField.Len())
		}
		if got := bodyField.At(0).(string); got != "only value" {
			t.Fatalf("body = %q, want %q", got, "only value")
		}
	})
}

func TestExtractArrowBucketedEnum(t *testing.T) {
	row := func(ts int64, hist ...enumCount) enumRow { return enumRow{ts: ts, hist: hist} }
	rowLast := func(ts int64, last string, hist ...enumCount) enumRow { return enumRow{ts: ts, hist: hist, last: last} }
	tests := []struct {
		name       string
		body       []byte
		wantTimes  []int64
		wantValues []string
		wantErr    string
	}{
		{
			name:       "most frequent category per bucket",
			body:       createTestArrowBucketedEnum([]enumRow{row(10, enumCount{"idle", 1}, enumCount{"run", 4}), row(20, enumCount{"idle", 3})}),
			wantTimes:  []int64{10, 20},
			wantValues: []string{"run", "idle"},
		},
		{
			name:       "ties go to the bucket's last value",
			body:       createTestArrowBucketedEnum([]enumRow{rowLast(10, "run", enumCount{"idle", 2}, enumCount{"run", 2})}),
			wantTimes:  []int64{10},
			wantValues: []string{"run"},
		},
		{
			// "run" is seen first (in the first bucket), so it wins the tie in the second,
			// whose last value "off" is not among the tied categories.
			name:       "other ties go to the category seen first",
			body:       createTestArrowBucketedEnum([]enumRow{row(10, enumCount{"run", 1}), rowLast(20, "off", enumCount{"idle", 2}, enumCount{"run", 2}, enumCount{"off", 1})}),
			wantTimes:  []int64{10, 20},
			wantValues: []string{"run", "run"},
		},
		{
			name:       "several record batches",
			body:       createTestArrowBucketedEnum([]enumRow{row(10, enumCount{"a", 1})}, []enumRow{row(20, enumCount{"b", 1})}),
			wantTimes:  []int64{10, 20},
			wantValues: []string{"a", "b"},
		},
		{
			name:       "schema-only stream",
			body:       createTestArrowBucketedEnum(),
			wantTimes:  []int64{},
			wantValues: []string{},
		},
		{
			name:    "missing histogram column",
			body:    createTestArrowBucketedNumeric([]int64{10}, []float64{1}, nil),
			wantErr: "missing end_bucket_timestamp, histogram, last_value or first_timestamp",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, _, err := decodeArrowGroups(tt.body, func() batchDecoder { return newEnumDecoder(backend.TimeRange{}) }, 0)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			gotTimes := []int64{}
			for _, tm := range result[0].TimePoints {
				gotTimes = append(gotTimes, tm.UnixNano())
			}
			if !slices.Equal(gotTimes, tt.wantTimes) || !slices.Equal(result[0].StringValues, tt.wantValues) {
				t.Errorf("got %v %v, want %v %v", gotTimes, result[0].StringValues, tt.wantTimes, tt.wantValues)
			}
		})
	}
}

func TestEnumBucketTimes(t *testing.T) {
	qm := NominalQueryModel{Channel: "state", Range: backend.TimeRange{From: time.Unix(0, 100), To: time.Unix(0, 200)}}
	tests := []struct {
		name     string
		row      enumRow
		wantTime int64
	}{
		{"single sample inside the range", enumRow{ts: 150, first: 120, hist: []enumCount{{"idle", 1}}}, 120},
		{"single sample before the range", enumRow{ts: 110, first: 95, hist: []enumCount{{"idle", 1}}}, 110},
		{"single sample after the range", enumRow{ts: 210, first: 205, hist: []enumCount{{"idle", 1}}}, 200},
		{"several samples at the right edge", enumRow{ts: 210, first: 150, hist: []enumCount{{"idle", 2}}}, 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			groups, _, err := decodeArrowGroups(createTestArrowBucketedEnum([]enumRow{tt.row}), func() batchDecoder { return newEnumDecoder(qm.Range) }, 0)
			if err != nil {
				t.Fatal(err)
			}
			frames := groupFrames(groups[0], true, qm, nullOrNonFinite)
			if got := frames[0].Fields[0].At(0).(time.Time); got.UnixNano() != tt.wantTime {
				t.Errorf("time = %d, want %d", got.UnixNano(), tt.wantTime)
			}
		})
	}
}

func TestEnumPointTransformation(t *testing.T) {
	ds := withCatalog(&Datasource{})

	t.Run("passes through resolved string value directly", func(t *testing.T) {
		result := createMockEnumPointComputeResult("active")
		qm := NominalQueryModel{
			Channel:  "status",
			AssetRid: "ri.nominal.asset.test",
		}

		resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
		if len(resp.Frames) != 1 {
			t.Fatalf("expected 1 frame, got %d", len(resp.Frames))
		}

		frame := resp.Frames[0]
		if len(frame.Fields) != 2 {
			t.Fatalf("expected 2 fields, got %d", len(frame.Fields))
		}

		valueField := frame.Fields[1]
		if valueField.Len() != 1 {
			t.Fatalf("expected 1 value, got %d", valueField.Len())
		}
		if v := valueField.At(0).(string); v != "active" {
			t.Errorf("expected %q, got %q", "active", v)
		}
	})

}

func TestTransformArrowBucketedNumericResponse(t *testing.T) {
	arrowBytes := createTestArrowBucketedNumeric(
		[]int64{1000000000000, 2000000000000, 3000000000000},
		[]float64{1.5, 2.5, 3.5},
		nil,
	)
	arrowPlot := computeapi.ArrowPlot{ArrowBinary: arrowBytes}
	response := computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(arrowPlot)

	ds := &Datasource{}
	qm := NominalQueryModel{Aggregations: []string{"MEAN"}}
	result, err := newTestQueryExecution(ds, nil).transformNominalResponseFromClient(response, qm)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsEnum {
		t.Error("expected IsEnum=false for Arrow bucketed numeric")
	}
	if len(result.Groups[0].AggSeries) != 1 {
		t.Fatalf("expected 1 AggSeries, got %d", len(result.Groups[0].AggSeries))
	}
	series := result.Groups[0].AggSeries[0]
	if series.Name != "mean" {
		t.Errorf("AggSeries[0].Name = %q, want %q", series.Name, "mean")
	}
	if len(series.TimePoints) != 3 {
		t.Fatalf("expected 3 time points, got %d", len(series.TimePoints))
	}
	if len(series.Values) != 3 {
		t.Fatalf("expected 3 values, got %d", len(series.Values))
	}
	if series.valueAt(0) == nil || *series.valueAt(0) != 1.5 {
		t.Errorf("Values[0] = %v, want 1.5", series.valueAt(0))
	}
	if series.valueAt(2) == nil || *series.valueAt(2) != 3.5 {
		t.Errorf("Values[2] = %v, want 3.5", series.valueAt(2))
	}
}

func TestTransformArrowMultiAggregation(t *testing.T) {
	ts := []int64{1000000000000, 2000000000000, 3000000000000}
	columns := map[string][]float64{
		"mean": {1.5, 2.5, 3.5},
		"min":  {1.0, 2.0, 3.0},
		"max":  {2.0, 3.0, 4.0},
	}
	arrowBytes := createTestArrowMultiAgg(ts, columns)
	arrowPlot := computeapi.ArrowPlot{ArrowBinary: arrowBytes}
	response := computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(arrowPlot)

	ds := &Datasource{}
	qm := NominalQueryModel{Aggregations: []string{"MEAN", "MIN", "MAX"}}
	result, err := newTestQueryExecution(ds, nil).transformNominalResponseFromClient(response, qm)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Groups[0].AggSeries) != 3 {
		t.Fatalf("expected 3 AggSeries, got %d", len(result.Groups[0].AggSeries))
	}

	expected := []struct {
		name  string
		first float64
		last  float64
	}{
		{"mean", 1.5, 3.5},
		{"min", 1.0, 3.0},
		{"max", 2.0, 4.0},
	}
	for i, exp := range expected {
		s := result.Groups[0].AggSeries[i]
		if s.Name != exp.name {
			t.Errorf("AggSeries[%d].Name = %q, want %q", i, s.Name, exp.name)
		}
		if len(s.TimePoints) != 3 {
			t.Errorf("AggSeries[%d] has %d time points, want 3", i, len(s.TimePoints))
		}
		if len(s.Values) != 3 {
			t.Errorf("AggSeries[%d] has %d values, want 3", i, len(s.Values))
		}
		if s.valueAt(0) == nil || *s.valueAt(0) != exp.first {
			t.Errorf("AggSeries[%d].Values[0] = %v, want %v", i, s.valueAt(0), exp.first)
		}
		if s.valueAt(2) == nil || *s.valueAt(2) != exp.last {
			t.Errorf("AggSeries[%d].Values[2] = %v, want %v", i, s.valueAt(2), exp.last)
		}
	}
}

func TestTransformArrowFirstLastPoint(t *testing.T) {
	endBucketTs := []int64{1000000000000, 2000000000000, 3000000000000}
	firstValues := []float64{10.0, 20.0, 30.0}
	firstTimestamps := []int64{900000000000, 1900000000000, 2900000000000}
	lastValues := []float64{15.0, 25.0, 35.0}
	lastTimestamps := []int64{999000000000, 1999000000000, 2999000000000}

	arrowBytes := createTestArrowFirstLast(t, endBucketTs, firstValues, firstTimestamps, lastValues, lastTimestamps)
	arrowPlot := computeapi.ArrowPlot{ArrowBinary: arrowBytes}
	response := computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(arrowPlot)

	ds := &Datasource{}
	qm := NominalQueryModel{Aggregations: []string{"FIRST_POINT", "LAST_POINT"}}
	result, err := newTestQueryExecution(ds, nil).transformNominalResponseFromClient(response, qm)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Groups[0].AggSeries) != 2 {
		t.Fatalf("expected 2 AggSeries, got %d", len(result.Groups[0].AggSeries))
	}

	// FIRST_POINT series
	first := result.Groups[0].AggSeries[0]
	if first.Name != "first" {
		t.Errorf("AggSeries[0].Name = %q, want %q", first.Name, "first")
	}
	if len(first.Values) != 3 {
		t.Fatalf("expected 3 values, got %d", len(first.Values))
	}
	if first.valueAt(0) == nil || *first.valueAt(0) != 10.0 {
		t.Errorf("first.valueAt(0) = %v, want 10.0", first.valueAt(0))
	}
	// FIRST_POINT uses its own timestamps, not end_bucket_timestamp.
	if first.TimePoints[0] != time.Unix(0, 900000000000) {
		t.Errorf("first.TimePoints[0] = %v, want %v", first.TimePoints[0], time.Unix(0, 900000000000))
	}

	// LAST_POINT series
	last := result.Groups[0].AggSeries[1]
	if last.Name != "last" {
		t.Errorf("AggSeries[1].Name = %q, want %q", last.Name, "last")
	}
	if last.valueAt(2) == nil || *last.valueAt(2) != 35.0 {
		t.Errorf("last.valueAt(2) = %v, want 35.0", last.valueAt(2))
	}
	if last.TimePoints[2] != time.Unix(0, 2999000000000) {
		t.Errorf("last.TimePoints[2] = %v, want %v", last.TimePoints[2], time.Unix(0, 2999000000000))
	}

	// First and last have different time axes.
	if first.TimePoints[0] == last.TimePoints[0] {
		t.Errorf("first and last should have different timestamps, both got %v", first.TimePoints[0])
	}
}

// Standard aggregations share end_bucket_timestamp. FIRST_POINT has its own
// timestamp column.
func TestTransformArrowMixedAggWithFirstPoint(t *testing.T) {
	pool := memory.DefaultAllocator
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "end_bucket_timestamp", Type: arrow.PrimitiveTypes.Int64},
		{Name: "mean", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "first_value", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "first_timestamp", Type: arrow.PrimitiveTypes.Int64},
	}, nil)

	endTs := []int64{1000000000000, 2000000000000}
	meanVals := []float64{5.0, 6.0}
	firstVals := []float64{4.0, 5.5}
	firstTs := []int64{900000000000, 1900000000000}

	tsBuilder := array.NewInt64Builder(pool)
	for _, v := range endTs {
		tsBuilder.Append(v)
	}
	tsArr := tsBuilder.NewArray()
	defer tsArr.Release()
	tsBuilder.Release()

	meanBuilder := array.NewFloat64Builder(pool)
	for _, v := range meanVals {
		meanBuilder.Append(v)
	}
	meanArr := meanBuilder.NewArray()
	defer meanArr.Release()
	meanBuilder.Release()

	firstValBuilder := array.NewFloat64Builder(pool)
	for _, v := range firstVals {
		firstValBuilder.Append(v)
	}
	firstValArr := firstValBuilder.NewArray()
	defer firstValArr.Release()
	firstValBuilder.Release()

	firstTsBuilder := array.NewInt64Builder(pool)
	for _, v := range firstTs {
		firstTsBuilder.Append(v)
	}
	firstTsArr := firstTsBuilder.NewArray()
	defer firstTsArr.Release()
	firstTsBuilder.Release()

	rec := array.NewRecord(schema, []arrow.Array{tsArr, meanArr, firstValArr, firstTsArr}, 2)
	defer rec.Release()

	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := writer.Write(rec); err != nil {
		panic(err)
	}
	writer.Close()

	arrowPlot := computeapi.ArrowPlot{ArrowBinary: buf.Bytes()}
	response := computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(arrowPlot)

	ds := &Datasource{}
	qm := NominalQueryModel{Aggregations: []string{"MEAN", "FIRST_POINT"}}
	result, err := newTestQueryExecution(ds, nil).transformNominalResponseFromClient(response, qm)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Groups[0].AggSeries) != 2 {
		t.Fatalf("expected 2 AggSeries, got %d", len(result.Groups[0].AggSeries))
	}

	// MEAN uses shared end_bucket_timestamp
	meanSeries := result.Groups[0].AggSeries[0]
	if meanSeries.Name != "mean" {
		t.Errorf("AggSeries[0].Name = %q, want %q", meanSeries.Name, "mean")
	}
	if meanSeries.TimePoints[0] != time.Unix(0, 1000000000000) {
		t.Errorf("mean.TimePoints[0] = %v, want %v", meanSeries.TimePoints[0], time.Unix(0, 1000000000000))
	}

	// FIRST_POINT uses its own first_timestamp
	firstSeries := result.Groups[0].AggSeries[1]
	if firstSeries.Name != "first" {
		t.Errorf("AggSeries[1].Name = %q, want %q", firstSeries.Name, "first")
	}
	if firstSeries.TimePoints[0] != time.Unix(0, 900000000000) {
		t.Errorf("first.TimePoints[0] = %v, want %v (should use first_timestamp, not end_bucket_timestamp)",
			firstSeries.TimePoints[0], time.Unix(0, 900000000000))
	}
}

func TestDisplayNameFromDS(t *testing.T) {
	ds := withCatalog(&Datasource{})

	t.Run("numeric path with data sets DisplayNameFromDS to channel name", func(t *testing.T) {
		values := []float64{1.0, 2.0}
		result := createMockArrowComputeResult(values)
		qm := NominalQueryModel{
			Channel:      "temperature",
			AssetRid:     "ri.nominal.asset.test",
			Aggregations: []string{AggMean},
		}

		resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
		if resp.Error != nil {
			t.Fatalf("unexpected error: %v", resp.Error)
		}
		if len(resp.Frames) != 1 {
			t.Fatalf("expected 1 frame, got %d", len(resp.Frames))
		}
		frame := resp.Frames[0]
		if len(frame.Fields) != 2 {
			t.Fatalf("expected 2 fields, got %d", len(frame.Fields))
		}
		valueField := frame.Fields[1]
		if valueField.Config == nil {
			t.Fatal("expected non-nil Config on value field")
		}
		if valueField.Config.DisplayNameFromDS != "temperature" {
			t.Errorf("DisplayNameFromDS = %q, want %q", valueField.Config.DisplayNameFromDS, "temperature")
		}
	})

	t.Run("a struct field's frames are named after the channel and the field", func(t *testing.T) {
		qm := NominalQueryModel{Channel: "pose", ChannelDataType: ChannelDataTypeStruct, StructFieldPath: "meta.span.max", Aggregations: []string{AggMean}}
		resp := newTestQueryExecution(ds, nil).transformBatchResult(createMockArrowComputeResult([]float64{1, 2}), qm)
		if resp.Error != nil || len(resp.Frames) != 1 {
			t.Fatalf("error = %v, frames = %d; want one frame", resp.Error, len(resp.Frames))
		}
		if got := resp.Frames[0].Fields[1].Config.DisplayNameFromDS; got != "pose.meta.span.max" {
			t.Errorf("DisplayNameFromDS = %q, want %q", got, "pose.meta.span.max")
		}
	})

	t.Run("an array element's frames are named after the channel and the index", func(t *testing.T) {
		qm := NominalQueryModel{Channel: "joints", ChannelDataType: ChannelDataTypeDoubleArray, ArrayIndex: "2", Aggregations: []string{AggMean}}
		resp := newTestQueryExecution(ds, nil).transformBatchResult(createMockArrowComputeResult([]float64{1, 2}), qm)
		if resp.Error != nil || len(resp.Frames) != 1 {
			t.Fatalf("error = %v, frames = %d; want one frame", resp.Error, len(resp.Frames))
		}
		if got := resp.Frames[0].Fields[1].Config.DisplayNameFromDS; got != "joints[2]" {
			t.Errorf("DisplayNameFromDS = %q, want %q", got, "joints[2]")
		}
	})

	t.Run("a run query's frames carry the run window, open or closed", func(t *testing.T) {
		end := int64(2000)
		for _, run := range []*runItem{{Rid: "r", Title: "T", StartMs: 1000, EndMs: &end}, {Rid: "r", Title: "T", StartMs: 1000}} {
			qm := NominalQueryModel{Channel: "temperature", AssetRid: "ri.nominal.asset.test", Aggregations: []string{AggMean}, Run: run}
			resp := newTestQueryExecution(ds, nil).transformBatchResult(createMockArrowComputeResult([]float64{1, 2}), qm)
			want := `{"runWindow":{"rid":"r","startMs":1000,"title":"T"}}`
			if run.EndMs != nil {
				want = `{"runWindow":{"endMs":2000,"rid":"r","startMs":1000,"title":"T"}}`
			}
			if got := string(mustMarshal(resp.Frames[0].Meta.Custom)); got != want {
				t.Errorf("custom = %s, want %s", got, want)
			}
		}
	})

	t.Run("LTTB path suffixes the display name like explicit aggregations", func(t *testing.T) {
		result := computeapi.ComputeWithUnitsResult{
			ComputeResult: computeapi.NewComputeNodeResultFromSuccess(
				computeapi.NewComputeNodeResponseFromArrowNumeric(
					computeapi.ArrowPlot{ArrowBinary: createTestArrowRawNumeric([]int64{100, 200}, []float64{1.0, 2.0})}),
			),
		}
		qm := NominalQueryModel{Channel: "temperature", AssetRid: "ri.nominal.asset.test", ExplicitAggregations: true, Aggregations: []string{AggLTTB}}

		resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
		if resp.Error != nil {
			t.Fatalf("unexpected error: %v", resp.Error)
		}
		frame := resp.Frames[0]
		if frame.Name != "temperature (lttb)" || frame.Fields[1].Config.DisplayNameFromDS != "temperature (lttb)" {
			t.Errorf("frame name = %q, DisplayNameFromDS = %q, want %q", frame.Name, frame.Fields[1].Config.DisplayNameFromDS, "temperature (lttb)")
		}
	})

	t.Run("LTTB value field is nullable only when a value is missing", func(t *testing.T) {
		for _, tc := range []struct {
			nulls []bool
			want  data.FieldType
		}{
			{nil, data.FieldTypeFloat64},
			{[]bool{false, true}, data.FieldTypeNullableFloat64},
		} {
			plot := computeapi.ArrowPlot{ArrowBinary: createTestArrowTwoColumn("timestamp", "value", []int64{100, 200}, []float64{1, 2}, tc.nulls)}
			result := computeapi.ComputeWithUnitsResult{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(
				computeapi.NewComputeNodeResponseFromArrowNumeric(plot))}
			qm := NominalQueryModel{Channel: "temperature", Aggregations: []string{AggLTTB}}
			resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
			if resp.Error != nil {
				t.Fatalf("unexpected error: %v", resp.Error)
			}
			if got := resp.Frames[0].Fields[1].Type(); got != tc.want {
				t.Errorf("nulls %v: value type = %s, want %s", tc.nulls, got, tc.want)
			}
		}
	})

	t.Run("enum path with data sets DisplayNameFromDS to channel name", func(t *testing.T) {
		result := createMockEnumComputeResult("on", "off")
		qm := NominalQueryModel{
			Channel:  "mode",
			AssetRid: "ri.nominal.asset.test",
		}

		resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
		if resp.Error != nil {
			t.Fatalf("unexpected error: %v", resp.Error)
		}
		if len(resp.Frames) != 1 {
			t.Fatalf("expected 1 frame, got %d", len(resp.Frames))
		}
		frame := resp.Frames[0]
		if len(frame.Fields) != 2 {
			t.Fatalf("expected 2 fields, got %d", len(frame.Fields))
		}
		valueField := frame.Fields[1]
		if valueField.Config == nil {
			t.Fatal("expected non-nil Config on value field")
		}
		if valueField.Config.DisplayNameFromDS != "mode" {
			t.Errorf("DisplayNameFromDS = %q, want %q", valueField.Config.DisplayNameFromDS, "mode")
		}
	})

}

// Checks FieldConfig.Unit wiring through transformBatchResult's three branches:
// multi-agg, enum, and legacy single-numeric. TestFieldConfigForNumeric and
// TestFieldConfigForEnum cover the builders in isolation.
func TestFieldConfigUnit(t *testing.T) {
	ds := withCatalog(&Datasource{})

	// Grafana ignores Unit on time fields today; this guards against a builder
	// applying FieldConfig to the wrong field.
	assertTimeFieldUnitFree := func(t *testing.T, frame *data.Frame) {
		t.Helper()
		if cfg := frame.Fields[0].Config; cfg != nil && cfg.Unit != "" {
			t.Errorf("time field must have no Unit, got %q", cfg.Unit)
		}
	}

	t.Run("enum path on Cel-tagged channel does NOT set Unit", func(t *testing.T) {
		// Enum branch, data present. Even with ChannelUnit set, enum/string
		// frames must not carry a unit; numeric formatting is meaningless.
		result := createMockEnumComputeResult("on", "off")
		result.UnitResult = unitResult("Cel") // would be wrong on an enum; builder must ignore it
		qm := NominalQueryModel{
			Channel:  "engine_state",
			AssetRid: "ri.nominal.asset.test",
		}

		resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
		if resp.Error != nil {
			t.Fatalf("unexpected error: %v", resp.Error)
		}
		valueField := resp.Frames[0].Fields[1]
		if valueField.Config.Unit != "" {
			t.Errorf("Unit = %q, want empty (enum frames carry no unit)", valueField.Config.Unit)
		}
		if valueField.Config.DisplayNameFromDS != "engine_state" {
			t.Errorf("DisplayNameFromDS = %q, want %q", valueField.Config.DisplayNameFromDS, "engine_state")
		}
		assertTimeFieldUnitFree(t, resp.Frames[0])
	})

	t.Run("multi-agg MEAN+COUNT+VARIANCE on Cel channel: MEAN has unit, COUNT/VARIANCE do not", func(t *testing.T) {
		// Multi-agg branch, data present.
		ts := []int64{1000000000000, 2000000000000}
		columns := map[string][]float64{
			"mean":     {10.0, 20.0},
			"count":    {5, 5},
			"variance": {1.5, 2.5},
		}
		arrowBytes := createTestArrowMultiAgg(ts, columns)
		arrowPlot := computeapi.ArrowPlot{ArrowBinary: arrowBytes}
		result := computeapi.ComputeWithUnitsResult{
			ComputeResult: computeapi.NewComputeNodeResultFromSuccess(
				computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(arrowPlot),
			),
			UnitResult: unitResult("Cel"),
		}
		qm := NominalQueryModel{
			Channel:              "engine_temp",
			AssetRid:             "ri.nominal.asset.test",
			Aggregations:         []string{AggMean, AggCount, AggVariance},
			ExplicitAggregations: true,
		}

		resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
		if resp.Error != nil {
			t.Fatalf("unexpected error: %v", resp.Error)
		}
		if len(resp.Frames) != 3 {
			t.Fatalf("expected 3 frames (mean, count, variance), got %d", len(resp.Frames))
		}

		// Frame order matches qm.Aggregations: [MEAN, COUNT, VARIANCE].
		expected := []struct {
			displayName string
			wantUnit    string
		}{
			{"engine_temp (mean)", "celsius"},
			{"engine_temp (count)", ""},
			{"engine_temp (variance)", ""},
		}
		for i, exp := range expected {
			valueField := resp.Frames[i].Fields[1]
			if valueField.Config == nil {
				t.Fatalf("frame[%d]: nil Config", i)
			}
			if valueField.Config.Unit != exp.wantUnit {
				t.Errorf("frame[%d] (%s).Unit = %q, want %q", i, exp.displayName, valueField.Config.Unit, exp.wantUnit)
			}
			if valueField.Config.DisplayNameFromDS != exp.displayName {
				t.Errorf("frame[%d].DisplayNameFromDS = %q, want %q", i, valueField.Config.DisplayNameFromDS, exp.displayName)
			}
			assertTimeFieldUnitFree(t, resp.Frames[i])
		}
	})
}

func unitResult(symbol string) computeapi.ComputeUnitResult {
	return computeapi.NewComputeUnitResultFromSingle(computeapi.NewUnitResultFromSuccess(unitsapi.UnitSymbol(symbol)))
}

// The unit of a numeric series comes from the compute result.
func TestFieldUnitFromComputeResult(t *testing.T) {
	ds := withCatalog(&Datasource{})
	tests := []struct {
		name   string
		result computeapi.ComputeUnitResult
		want   string
	}{
		{"unit", unitResult(" Cel "), "celsius"},
		{"empty unit", unitResult(""), ""},
		{"no unit available", computeapi.NewComputeUnitResultFromSingle(computeapi.NewUnitResultFromNoUnitAvailable(nil)), ""},
		{"no unit result", computeapi.ComputeUnitResult{}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := createMockArrowComputeResult([]float64{1, 2})
			result.UnitResult = tt.result
			qm := NominalQueryModel{Channel: "engine_temp", AssetRid: "ri.nominal.asset.test", Aggregations: []string{AggMean}}
			resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
			if resp.Error != nil {
				t.Fatalf("unexpected error: %v", resp.Error)
			}
			if got := resp.Frames[0].Fields[1].Config.Unit; got != tt.want {
				t.Errorf("Unit = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFieldConfigForNumeric(t *testing.T) {
	// Only the helper's own behavior: mapped unit applied, unit suppressed when
	// the aggregation does not carry it, and suffix fallthrough for symbols not
	// in unitSymbolToGrafanaID. TestFieldConfigUnit covers the frame paths.
	tests := []struct {
		name               string
		channelUnit        string
		displayName        string
		carriesChannelUnit bool
		wantUnit           string
		wantDispName       string
	}{
		{
			name:               "applies mapped Grafana unit",
			channelUnit:        "Cel",
			displayName:        "engine_temp (mean)",
			carriesChannelUnit: true,
			wantUnit:           "celsius",
			wantDispName:       "engine_temp (mean)",
		},
		{
			name:               "suppresses unit when aggregation does not carry channel unit",
			channelUnit:        "Cel",
			displayName:        "engine_temp (count)",
			carriesChannelUnit: false,
			wantUnit:           "",
			wantDispName:       "engine_temp (count)",
		},
		{
			name:               "falls through to explicit suffix for unmapped symbol",
			channelUnit:        "asdfsdfs",
			displayName:        "weird_channel",
			carriesChannelUnit: true,
			wantUnit:           "suffix:asdfsdfs",
			wantDispName:       "weird_channel",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qm := &NominalQueryModel{ChannelUnit: tt.channelUnit, Channel: "engine_temp"}
			got := fieldConfigForNumeric(qm, tt.displayName, tt.carriesChannelUnit)
			if got.Unit != tt.wantUnit {
				t.Errorf("Unit = %q, want %q", got.Unit, tt.wantUnit)
			}
			if got.DisplayNameFromDS != tt.wantDispName {
				t.Errorf("DisplayNameFromDS = %q, want %q", got.DisplayNameFromDS, tt.wantDispName)
			}
		})
	}
}

func TestErrorMessageFormatPreservation(t *testing.T) {
	ds := withCatalog(&Datasource{})

	t.Run("numeric channel error retains original format without hint", func(t *testing.T) {
		result := createMockErrorResult(404, "CHANNEL_NOT_FOUND")
		qm := NominalQueryModel{
			Channel:  "temperature",
			AssetRid: "ri.nominal.asset.test",
		}
		resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
		if resp.Error == nil {
			t.Fatal("expected error response")
		}
		errMsg := resp.Error.Error()
		if !strings.Contains(errMsg, "Compute error: CHANNEL_NOT_FOUND (code: 404)") {
			t.Errorf("expected original error format, got: %s", errMsg)
		}
		if strings.Contains(errMsg, "Hint:") {
			t.Errorf("numeric channel errors should not have hints, got: %s", errMsg)
		}
	})

	t.Run("generic compute error retains original format without hint", func(t *testing.T) {
		result := createMockErrorResult(500, "Compute:InternalError")
		qm := NominalQueryModel{
			Channel:  "pressure",
			AssetRid: "ri.nominal.asset.test",
		}
		resp := newTestQueryExecution(ds, nil).transformBatchResult(result, qm)
		if resp.Error == nil {
			t.Fatal("expected error response")
		}
		errMsg := resp.Error.Error()
		if !strings.Contains(errMsg, "Compute error: Compute:InternalError (code: 500)") {
			t.Errorf("expected original error format, got: %s", errMsg)
		}
		if strings.Contains(errMsg, "Hint:") {
			t.Errorf("generic errors should not have hints, got: %s", errMsg)
		}
	})

	for _, tc := range []struct {
		errType, dataType, want string
	}{
		{"Compute:ChannelHasWrongType", "string", "Channel `status` is not a string channel. This data source can query numeric, string, log, struct and array channels. If it is one of those, re-select the channel to update its type. (Compute:ChannelHasWrongType)"},
		{"Compute:ChannelHasWrongType", "", "Channel `status` is not a numeric channel. This data source can query numeric, string, log, struct and array channels. If it is one of those, re-select the channel to update its type. (Compute:ChannelHasWrongType)"},
		{"ChannelHasWrongType", "numeric", "Channel `status` is not a numeric channel. This data source can query numeric, string, log, struct and array channels. If it is one of those, re-select the channel to update its type. (ChannelHasWrongType)"},
	} {
		t.Run("wrong channel type "+tc.errType+" "+tc.dataType, func(t *testing.T) {
			qm := NominalQueryModel{Channel: "status", AssetRid: "ri.nominal.asset.test", ChannelDataType: tc.dataType}
			resp := newTestQueryExecution(ds, nil).transformBatchResult(createMockErrorResult(400, tc.errType), qm)
			if resp.Error == nil || resp.Error.Error() != tc.want {
				t.Errorf("error = %v, want %q", resp.Error, tc.want)
			}
		})
	}

	const missingRid = "ri.scout.gov-staging.asset.00000000-0000-0000-0000-000000000000"
	for _, tc := range []struct {
		name, templateSource, want string
	}{
		{"missing literal asset", "", "Asset `" + missingRid + "` not found."},
		{"missing templated asset", "${asset}", "Asset is `${asset}`, currently `" + missingRid + "`. No asset has that RID. Check that variable."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qm := NominalQueryModel{Channel: "temperature", AssetRid: missingRid}
			qm.TemplateSources.AssetRid = tc.templateSource
			resp := newTestQueryExecution(ds, nil).transformBatchResult(createMockErrorResult(404, "Assets:AssetNotFound"), qm)
			if resp.Error == nil || resp.Error.Error() != tc.want {
				t.Fatalf("error = %v, want %q", resp.Error, tc.want)
			}
		})
	}

	t.Run("missing source errors name the channel and its source", func(t *testing.T) {
		for _, tc := range []struct {
			errType string
			qm      NominalQueryModel
			want    string
		}{
			{
				"LogicalSeries:UnableToResolve",
				NominalQueryModel{Channel: "col_1", DatasetRid: "ri.catalog.main.dataset.abc"},
				`Channel "col_1" or dataset ri.catalog.main.dataset.abc not found (LogicalSeries:UnableToResolve)`,
			},
			{
				"LogicalSeries:UnableToResolve",
				NominalQueryModel{Channel: "col_1", AssetRid: "ri.nominal.asset.test", DataScopeName: "mavlink"},
				`Channel "col_1" not found in data scope "mavlink" (LogicalSeries:UnableToResolve)`,
			},
			{
				"Compute:SelectSeriesResolvedNoChannels",
				NominalQueryModel{Channel: "col_1", AssetRid: "ri.nominal.asset.test", DataScopeName: "mavlink"},
				`Found no data in data scope "mavlink" (Compute:SelectSeriesResolvedNoChannels). Check that the asset has this data scope.`,
			},
		} {
			result := createMockErrorResult(400, tc.errType)
			resp := newTestQueryExecution(ds, nil).transformBatchResult(result, tc.qm)
			if resp.Error == nil || resp.Error.Error() != tc.want {
				t.Errorf("got %v, want %q", resp.Error, tc.want)
			}
		}
	})

	t.Run("a run query with no data in the run returns an empty frame with a warning", func(t *testing.T) {
		qm := NominalQueryModel{Channel: "col_1", AssetRid: "ri.nominal.asset.test", DataScopeName: "mavlink", Run: &runItem{Rid: "ri.scout.main.run.1", Title: "Flight 3"}}
		resp := newTestQueryExecution(ds, nil).transformBatchResult(createMockErrorResult(400, "Compute:SelectSeriesResolvedNoChannels"), qm)
		if resp.Error != nil || len(resp.Frames) != 1 || len(resp.Frames[0].Fields) != 0 {
			t.Fatalf("response = %+v, want one fieldless frame", resp)
		}
		want := `Channel "col_1" has no data in data scope "mavlink" of run Flight 3 for this time range.`
		if notices := resp.Frames[0].Meta.Notices; len(notices) != 1 || notices[0].Text != want {
			t.Errorf("notices = %v, want %q", notices, want)
		}
		if got := string(mustMarshal(resp.Frames[0].Meta.Custom)); got != `{"runWindow":{"rid":"ri.scout.main.run.1","startMs":0,"title":"Flight 3"}}` {
			t.Errorf("custom = %s, want the run window", got)
		}
	})

	t.Run("a filter that matches nothing returns an empty frame with a warning", func(t *testing.T) {
		qm := NominalQueryModel{Channel: "col_1", AssetRid: "ri.nominal.asset.test", DataScopeName: "mavlink", Run: &runItem{Rid: "r", Title: "T"},
			TagFilters: []TagFilter{{Key: "vehicle", Operator: "=", Values: []string{"a"}}}}
		resp := newTestQueryExecution(ds, nil).transformBatchResult(createMockErrorResult(400, "Compute:SelectSeriesResolvedNoChannels"), qm)
		if resp.Error != nil || len(resp.Frames) != 1 || len(resp.Frames[0].Fields) != 0 {
			t.Fatalf("want one fieldless frame, got %+v", resp)
		}
		meta := resp.Frames[0].Meta
		if want, _ := noMatchNotice(qm); len(meta.Notices) != 1 || meta.Notices[0] != want {
			t.Errorf("notices = %+v, want %+v", meta.Notices, want)
		}
		if meta.Custom == nil {
			t.Error("want the run window")
		}
	})
}

// A per-query compute error keeps the status Nominal gave it and is reported as a downstream
// error, so Grafana does not count it against the plugin.
func TestComputeErrorResultStatus(t *testing.T) {
	const (
		rateLimit = "Nominal's request limit for this account was reached. Narrow the time range or retry shortly."
		quota     = "Nominal's read quota for this account was used up. Narrow the time range or retry in a few minutes."
		busy      = "Too many Nominal queries are running at once for this account. Retry shortly or load fewer panels at once."
		shared    = " All dashboards using this data source share one Nominal account's limits."
	)
	ds := withCatalog(&Datasource{})
	for _, tc := range []struct {
		code     int
		errType  string
		authMode string
		want     string // the whole message, or "" to check only the status
	}{
		{400, "Compute:ChannelHasWrongType", "", ""},
		{400, "LogicalSeries:UnableToResolve", "", ""},
		{403, "Compute:NotAuthorized", "", ""},
		{404, "Assets:AssetNotFound", "", ""},
		{500, "INTERNAL", "", ""},
		{429, "user-quota-exceeded", "", quota + shared + " [channel=temp, reason=user-quota-exceeded]"},
		{429, "user-quota-exceeded", "oauth", quota + " [channel=temp, reason=user-quota-exceeded]"},
		{429, "Example:ReadQuotaExceeded", "oauth", quota + " [channel=temp, reason=Example:ReadQuotaExceeded]"},
		{429, "too-many-concurrent-queries", "", busy + shared + " [channel=temp, reason=too-many-concurrent-queries]"},
		{429, "application-concurrent-query-limit-exceeded", "oauth", busy + " [channel=temp, reason=application-concurrent-query-limit-exceeded]"},
		{429, "Default:TooManyRequests", "oauth", rateLimit + " [channel=temp, reason=Default:TooManyRequests]"},
		{503, "qos-unavailable", "", "Nominal is busy. Retry shortly. [channel=temp, reason=qos-unavailable]"},
		{503, "qos-unavailable", "oauth", "Nominal is busy. Retry shortly. [channel=temp, reason=qos-unavailable]"},
	} {
		t.Run(fmt.Sprintf("%d %s %s", tc.code, tc.errType, tc.authMode), func(t *testing.T) {
			config := &models.PluginSettings{AuthMode: tc.authMode, Secrets: &models.SecretPluginSettings{AuthToken: "test-key"}}
			qm := NominalQueryModel{Channel: "temp", AssetRid: "ri.nominal.asset.test", DataScopeName: "ds"}
			resp := newTestQueryExecution(ds, config).transformBatchResult(createMockErrorResult(tc.code, tc.errType), qm)
			if resp.Error == nil {
				t.Fatal("expected an error")
			}
			if int(resp.Status) != tc.code || resp.ErrorSource != backend.ErrorSourceDownstream {
				t.Errorf("status = %v, source = %v; want %d downstream", resp.Status, resp.ErrorSource, tc.code)
			}
			if tc.want != "" && resp.Error.Error() != tc.want {
				t.Errorf("error = %q, want %q", resp.Error, tc.want)
			}
		})
	}
}

// Grafana's state timeline shows "No data" only for a response with no frames. Tag filters or split
// keys that match nothing are the exception: their warning needs a frame to ride on.
func TestEmptyComputeResultsReturnNoFrames(t *testing.T) {
	arrowNumeric := func(arrow []byte) computeapi.ComputeWithUnitsResult {
		return arrowResult(computeapi.NewComputeNodeResponseFromArrowNumeric(computeapi.ArrowPlot{ArrowBinary: arrow}))
	}
	split := []string{"vehicle"}
	tests := []struct {
		name     string
		result   computeapi.ComputeWithUnitsResult
		qm       NominalQueryModel
		filtered bool
	}{
		{"mean with no buckets", createMockArrowComputeResult([]float64{}), NominalQueryModel{Aggregations: []string{AggMean}}, false},
		{"min and max with only missing buckets", arrowNumeric(createTestArrowMultiAggWithNullPattern(t,
			[]int64{1000000000000}, map[string][]float64{"min": {0}, "max": {0}}, func(int, int) bool { return true })),
			NominalQueryModel{Aggregations: []string{AggMin, AggMax}, ExplicitAggregations: true}, false},
		{"lttb with no points", arrowNumeric(createTestArrowRawNumeric([]int64{}, []float64{})), NominalQueryModel{Aggregations: []string{AggLTTB}}, false},
		{"bucketed enum with no rows", createMockEnumComputeResult(), NominalQueryModel{ChannelDataType: "string"}, false},
		{"nil enum point", arrowResult(computeapi.NewComputeNodeResponseFromEnumPoint(nil)), NominalQueryModel{ChannelDataType: "string"}, false},
		{"mean with no buckets and tag filters", createMockArrowComputeResult([]float64{}), NominalQueryModel{Aggregations: []string{AggMean}}, true},
		{"enum with no rows and tag filters", createMockEnumComputeResult(), NominalQueryModel{ChannelDataType: "string"}, true},
		{"split without groups", arrowResult(groupedArm()), NominalQueryModel{Aggregations: []string{AggMean}, SplitByTags: split}, false},
		{"split where every group is empty", arrowResult(groupedArm(
			lttbGroup(map[string]string{"vehicle": "a"}, []int64{}, []float64{}),
			lttbGroup(map[string]string{"vehicle": "b"}, []int64{}, []float64{}),
		)), NominalQueryModel{Aggregations: []string{AggLTTB}, SplitByTags: split}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.qm.Channel, tt.qm.AssetRid = "speed", "ri.nominal.asset.test"
			if tt.filtered {
				tt.qm.TagFilters = []TagFilter{{Key: "vehicle", Operator: "=", Values: []string{"a"}}}
			}
			resp := newTestQueryExecution(withCatalog(&Datasource{}), nil).transformBatchResult(tt.result, tt.qm)
			if resp.Error != nil {
				t.Fatalf("unexpected error: %v", resp.Error)
			}
			want, noMatch := noMatchNotice(tt.qm)
			if !noMatch {
				if len(resp.Frames) != 0 {
					t.Fatalf("got %d frames, want none", len(resp.Frames))
				}
				return
			}
			if len(resp.Frames) != 1 || resp.Frames[0].Name != "speed" || len(resp.Frames[0].Fields) != 0 {
				t.Fatalf("want one fieldless speed frame, got %v", resp.Frames)
			}
			if len(resp.Frames[0].Meta.Notices) != 1 || resp.Frames[0].Meta.Notices[0] != want {
				t.Errorf("notices = %+v, want [%+v]", resp.Frames[0].Meta.Notices, want)
			}
		})
	}
}

// Compute leaves out points where a struct field is missing or of another type, so an empty struct
// field result carries a warning that points at the path. With tag filters, the filters' warning
// is shown instead, naming the path too.
func TestEmptyStructFieldResultWarns(t *testing.T) {
	filters := []TagFilter{{Key: "vehicle", Operator: "=", Values: []string{"a"}}}
	tests := []struct {
		name       string
		result     computeapi.ComputeWithUnitsResult
		fieldType  string
		tagFilters []TagFilter
		want       string
	}{
		{"numeric field", createMockArrowComputeResult([]float64{}), "", nil,
			"No numeric values at `meta.span.max` in channel `pose` in this time range. If the channel has data here, check the field path and its type."},
		{"string field", createMockEnumComputeResult(), ChannelDataTypeString, nil,
			"No string values at `meta.span.max` in channel `pose` in this time range. If the channel has data here, check the field path and its type."},
		{"field with tag filters", createMockArrowComputeResult([]float64{}), "", filters,
			"No data for channel \"pose\" at `meta.span.max` with the tag filters vehicle = a. Check the filters, the field path and the time range."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qm := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.test", Channel: "pose", ChannelDataType: ChannelDataTypeStruct,
				StructFieldPath: "meta.span.max", StructFieldType: tt.fieldType, Aggregations: []string{AggMean}, TagFilters: tt.tagFilters}
			resp := newTestQueryExecution(withCatalog(&Datasource{}), nil).transformBatchResult(tt.result, qm)
			if resp.Error != nil || len(resp.Frames) != 1 || len(resp.Frames[0].Fields) != 0 {
				t.Fatalf("error = %v, frames = %v; want one fieldless frame", resp.Error, resp.Frames)
			}
			if notices := resp.Frames[0].Meta.Notices; len(notices) != 1 || notices[0].Text != tt.want {
				t.Errorf("notices = %+v, want %q", notices, tt.want)
			}
		})
	}
}

// Compute leaves out points whose array has no element at the index, so an empty array element
// result carries a warning that names the index.
func TestEmptyArrayElementResultWarns(t *testing.T) {
	filters := []TagFilter{{Key: "vehicle", Operator: "=", Values: []string{"a"}}}
	tests := []struct {
		name       string
		result     computeapi.ComputeWithUnitsResult
		dataType   string
		tagFilters []TagFilter
		want       string
	}{
		{"double array", createMockArrowComputeResult([]float64{}), ChannelDataTypeDoubleArray, nil,
			"No values at index 7 in channel `joints` in this time range. If the channel has data here, check the index."},
		{"string array", createMockEnumComputeResult(), ChannelDataTypeStringArray, nil,
			"No values at index 7 in channel `joints` in this time range. If the channel has data here, check the index."},
		{"with tag filters", createMockArrowComputeResult([]float64{}), ChannelDataTypeDoubleArray, filters,
			"No data for channel \"joints\" at index 7 with the tag filters vehicle = a. Check the filters, the index and the time range."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qm := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.test", Channel: "joints", ChannelDataType: tt.dataType,
				ArrayIndex: "7", Aggregations: []string{AggMean}, TagFilters: tt.tagFilters}
			resp := newTestQueryExecution(withCatalog(&Datasource{}), nil).transformBatchResult(tt.result, qm)
			if resp.Error != nil || len(resp.Frames) != 1 || len(resp.Frames[0].Fields) != 0 {
				t.Fatalf("error = %v, frames = %v; want one fieldless frame", resp.Error, resp.Frames)
			}
			if notices := resp.Frames[0].Meta.Notices; len(notices) != 1 || notices[0].Text != tt.want {
				t.Errorf("notices = %+v, want %q", notices, tt.want)
			}
		})
	}
}

func TestNoMatchNoticeText(t *testing.T) {
	filters := []TagFilter{{Key: "vehicle", Operator: "=", Values: []string{"a"}}}
	split := []string{"site", "unit"}
	for _, tc := range []struct {
		qm   NominalQueryModel
		want string
	}{
		{
			NominalQueryModel{Channel: "speed", DatasetRid: "ri.catalog.main.dataset.abc", SplitByTags: split},
			`No data for channel "speed" with split by site, unit. Check the split keys and the time range.`,
		},
		{
			NominalQueryModel{Channel: "speed", AssetRid: "ri.nominal.asset.test", DataScopeName: "mavlink", TagFilters: filters, SplitByTags: split},
			`No data for channel "speed" in data scope "mavlink" with the tag filters vehicle = a and split by site, unit. Check the filters, the split keys, the data scope and the time range.`,
		},
		{
			NominalQueryModel{Channel: "speed", DatasetRid: "ri.catalog.main.dataset.abc", AdHocFilters: filters},
			`No data for channel "speed" with the tag filters vehicle = a. Check the filters and the time range.`,
		},
	} {
		if got, _ := noMatchNotice(tc.qm); got.Text != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}

func arrowResult(response computeapi.ComputeNodeResponse) computeapi.ComputeWithUnitsResult {
	return computeapi.ComputeWithUnitsResult{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(response)}
}

// groupedNumericFixture has groups c, a, b in stream order, two rows each, with mean and max.
func groupedNumericFixture(grouping *testGrouping) []byte {
	return createTestArrowMultiAggGrouped(nil,
		[]int64{100, 200, 100, 200, 100, 200},
		map[string][]float64{"mean": {1, 2, 3, 4, 5, 6}, "max": {10, 20, 30, 40, 50, 60}},
		nil, grouping)
}

var groupedTags = []string{`{"site":"c"}`, `{"site":"c"}`, `{"site":"a"}`, `{"site":"a"}`, `{"site":"b"}`, `{"site":"b"}`}

// transformFrames transforms a successful response and fails the test on an error.
func transformFrames(t *testing.T, response computeapi.ComputeNodeResponse, qm NominalQueryModel) data.Frames {
	t.Helper()
	resp := newTestQueryExecution(&Datasource{}, nil).transformBatchResult(arrowResult(response), qm)
	if resp.Error != nil {
		t.Fatalf("unexpected error: %v", resp.Error)
	}
	return resp.Frames
}

func TestGroupedNumericResponse(t *testing.T) {
	qm := NominalQueryModel{Channel: "temp", Aggregations: []string{AggMean, AggMax}, ExplicitAggregations: true}
	for _, dictionary := range []bool{true, false} {
		t.Run(fmt.Sprintf("dictionary=%v", dictionary), func(t *testing.T) {
			plot := computeapi.ArrowPlot{ArrowBinary: groupedNumericFixture(&testGrouping{tags: groupedTags, dictionary: dictionary})}
			frames := transformFrames(t, computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(plot), qm)
			type want struct {
				name   string
				labels data.Labels
				values []float64
			}
			// Groups sort by their labels, and each group lists its aggregations in request order.
			wants := []want{
				{"temp (mean) site=a", data.Labels{"site": "a", aggregationLabel: "mean"}, []float64{3, 4}},
				{"temp (max) site=a", data.Labels{"site": "a", aggregationLabel: "max"}, []float64{30, 40}},
				{"temp (mean) site=b", data.Labels{"site": "b", aggregationLabel: "mean"}, []float64{5, 6}},
				{"temp (max) site=b", data.Labels{"site": "b", aggregationLabel: "max"}, []float64{50, 60}},
				{"temp (mean) site=c", data.Labels{"site": "c", aggregationLabel: "mean"}, []float64{1, 2}},
				{"temp (max) site=c", data.Labels{"site": "c", aggregationLabel: "max"}, []float64{10, 20}},
			}
			if len(frames) != len(wants) {
				t.Fatalf("got %d frames, want %d", len(frames), len(wants))
			}
			for i, w := range wants {
				frame := frames[i]
				value := frame.Fields[1]
				var got []float64
				for j := 0; j < value.Len(); j++ {
					v, _ := value.FloatAt(j)
					got = append(got, v)
				}
				if frame.Name != w.name || value.Config.DisplayNameFromDS != w.name || !maps.Equal(value.Labels, w.labels) || !slices.Equal(got, w.values) {
					t.Errorf("frame %d = %q %v %v (display %q), want %q %v %v", i, frame.Name, value.Labels, got, value.Config.DisplayNameFromDS, w.name, w.labels, w.values)
				}
				if value.Type() != data.FieldTypeFloat64 {
					t.Errorf("frame %d value type = %s, want float64 when no value is missing", i, value.Type())
				}
				if frame.Meta == nil || frame.Meta.Type != data.FrameTypeTimeSeriesMulti || frame.Meta.TypeVersion != (data.FrameTypeVersion{0, 1}) {
					t.Errorf("frame %d meta = %+v, want timeseries-multi 0.1", i, frame.Meta)
				}
			}
		})
	}
}

func TestEmptyTagsRenderLikeNoTagsColumn(t *testing.T) {
	qm := NominalQueryModel{Channel: "temp", Aggregations: []string{AggMean, AggMax}, ExplicitAggregations: true}
	render := func(grouping *testGrouping) []string {
		plot := computeapi.ArrowPlot{ArrowBinary: groupedNumericFixture(grouping)}
		frames := transformFrames(t, computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(plot), qm)
		out := make([]string, len(frames))
		for i, frame := range frames {
			b, err := data.FrameToJSON(frame, data.IncludeAll)
			if err != nil {
				t.Fatal(err)
			}
			out[i] = string(b)
		}
		return out
	}
	want := render(nil)
	if got := render(&testGrouping{tags: slices.Repeat([]string{`{}`}, 6)}); !slices.Equal(got, want) {
		t.Errorf("frames with empty tags:\n%v\nwant:\n%v", got, want)
	}
}

func TestGroupedNumericSingleAggregationHasNoAggregationLabel(t *testing.T) {
	plot := computeapi.ArrowPlot{ArrowBinary: createTestArrowMultiAggGrouped(nil, []int64{100, 200}, map[string][]float64{"mean": {1, 2}}, nil,
		&testGrouping{tags: []string{`{"site":"a","unit":"1"}`, `{"site":"a","unit":"1"}`}})}
	frames := transformFrames(t, computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(plot),
		NominalQueryModel{Channel: "temp", Aggregations: []string{AggMean}, ExplicitAggregations: true})
	if len(frames) != 1 {
		t.Fatalf("got %v", frames)
	}
	if labels := frames[0].Fields[1].Labels; !maps.Equal(labels, data.Labels{"site": "a", "unit": "1"}) || frames[0].Name != "temp (mean) site=a unit=1" {
		t.Errorf("labels = %v, name = %q", labels, frames[0].Name)
	}
}

func TestSplitTagNamedLikeAggregationLabelKeepsItsValue(t *testing.T) {
	tags := []string{`{"nominal.aggregation":"front"}`, `{"nominal.aggregation":"front"}`}
	plot := computeapi.ArrowPlot{ArrowBinary: createTestArrowMultiAggGrouped(nil, []int64{100, 200},
		map[string][]float64{"mean": {1, 2}, "max": {3, 4}}, nil, &testGrouping{tags: tags})}
	frames := transformFrames(t, computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(plot),
		NominalQueryModel{Channel: "temp", Aggregations: []string{AggMean, AggMax}, ExplicitAggregations: true})
	if len(frames) != 2 {
		t.Fatalf("got %v", frames)
	}
	for i, name := range []string{"temp (mean) nominal.aggregation=front", "temp (max) nominal.aggregation=front"} {
		frame := frames[i]
		if labels := frame.Fields[1].Labels; frame.Name != name || !maps.Equal(labels, data.Labels{aggregationLabel: "front"}) {
			t.Errorf("frame %d = %q %v, want %q with the tag's value", i, frame.Name, labels, name)
		}
	}
}

func TestV4TableWithoutTagsMatchesV3(t *testing.T) {
	ts := []int64{100, 200, 300}
	qm := NominalQueryModel{Channel: "temp", Aggregations: []string{AggMean}}
	decode := func(columns map[string][]float64) data.Frames {
		plot := computeapi.ArrowPlot{ArrowBinary: createTestArrowMultiAgg(ts, columns)}
		return transformFrames(t, computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(plot), qm)
	}
	v3 := decode(map[string][]float64{"mean": {1, 2, 3}})
	v4 := decode(map[string][]float64{"mean": {1, 2, 3}, "global_min": {0, 0, 0}, "global_max": {9, 9, 9}})
	if !reflect.DeepEqual(v3, v4) {
		t.Errorf("V4 frames differ from V3:\n%v\n%v", v3[0].Fields, v4[0].Fields)
	}
	if v4[0].Meta != nil {
		t.Errorf("ungrouped frame meta = %+v, want nil", v4[0].Meta)
	}
}

func TestGroupSpanningRecordBatches(t *testing.T) {
	qm := NominalQueryModel{Channel: "temp", Aggregations: []string{AggMean, AggMax}, ExplicitAggregations: true}
	decode := func(batchRows []int64) data.Frames {
		plot := computeapi.ArrowPlot{ArrowBinary: groupedNumericFixture(&testGrouping{tags: groupedTags, dictionary: true, batchRows: batchRows})}
		return transformFrames(t, computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(plot), qm)
	}
	// Group a starts in the first batch and ends in the second.
	whole := decode(nil)
	for _, batchRows := range [][]int64{{3, 3}, {1, 4, 1}, {1, 1, 1, 1, 1, 1}} {
		if !reflect.DeepEqual(whole, decode(batchRows)) {
			t.Errorf("batches %v differ from one batch", batchRows)
		}
	}
}

func TestGroupedEnumResponse(t *testing.T) {
	rows := func(tags string, ts int64, values ...string) []enumRow {
		var out []enumRow
		for i, v := range values {
			out = append(out, enumRow{ts: ts + int64(i)*10, hist: []enumCount{{v, 1}}, tags: tags})
		}
		return out
	}
	// Group a spans the two batches.
	binary := createTestArrowBucketedEnum(
		append(rows(`{"site":"b"}`, 100, "on", "off"), rows(`{"site":"a"}`, 100, "idle")...)[:3],
		rows(`{"site":"a"}`, 110, "idle2"),
	)
	frames := transformFrames(t, computeapi.NewComputeNodeResponseFromArrowBucketedEnum(computeapi.ArrowPlot{ArrowBinary: binary}),
		NominalQueryModel{Channel: "mode"})
	if len(frames) != 2 {
		t.Fatalf("got %d frames, want 2", len(frames))
	}
	for i, w := range []struct {
		name   string
		labels data.Labels
		values []string
	}{
		{"mode site=a", data.Labels{"site": "a"}, []string{"idle", "idle2"}},
		{"mode site=b", data.Labels{"site": "b"}, []string{"on", "off"}},
	} {
		frame := frames[i]
		value := frame.Fields[1]
		var got []string
		for j := 0; j < value.Len(); j++ {
			got = append(got, value.At(j).(string))
		}
		if frame.Name != w.name || value.Config.DisplayNameFromDS != w.name || !maps.Equal(value.Labels, w.labels) || !slices.Equal(got, w.values) {
			t.Errorf("frame %d = %q %v %v, want %q %v %v", i, frame.Name, value.Labels, got, w.name, w.labels, w.values)
		}
		if frame.Meta == nil || frame.Meta.Type != data.FrameTypeTable || frame.Meta.PreferredVisualization != data.VisTypeTable {
			t.Errorf("frame %d meta = %+v, want the table meta", i, frame.Meta)
		}
	}
}

func groupedArm(groups ...computeapi.GroupedComputeNodeResponse) computeapi.ComputeNodeResponse {
	return computeapi.NewComputeNodeResponseFromGrouped(computeapi.GroupedComputeNodeResponses{Responses: groups})
}

func lttbGroup(tags map[string]string, ts []int64, values []float64) computeapi.GroupedComputeNodeResponse {
	return computeapi.GroupedComputeNodeResponse{
		Grouping: computeapi.NewGroupingFromTagsWithValues(tags),
		Response: computeapi.NewComputeNodeResponseFromArrowNumeric(computeapi.ArrowPlot{ArrowBinary: createTestArrowRawNumeric(ts, values)}),
	}
}

func TestGroupedArmWithEmptyTagsRendersLikeUngrouped(t *testing.T) {
	qm := NominalQueryModel{Channel: "temp", Aggregations: []string{AggLTTB}}
	ts, values := []int64{100, 200}, []float64{1, 2}
	plain := computeapi.NewComputeNodeResponseFromArrowNumeric(computeapi.ArrowPlot{ArrowBinary: createTestArrowRawNumeric(ts, values)})
	got := transformFrames(t, groupedArm(lttbGroup(map[string]string{}, ts, values)), qm)
	if want := transformFrames(t, plain, qm); !reflect.DeepEqual(got, want) {
		t.Errorf("grouped frames with empty tags differ from ungrouped:\n%v\n%v", got[0].Meta, want[0].Meta)
	}
}

func TestGroupedArmSortsGroupsByLabels(t *testing.T) {
	tests := []struct {
		name   string
		groups []map[string]string
		want   []string
	}{
		// Groups sort by their labels (rig first), and names list key=value pairs in key order.
		{"by label key", []map[string]string{{"site": "b", "rig": "1"}, {"site": "a", "rig": "2"}}, []string{"temp rig=1 site=b", "temp rig=2 site=a"}},
		{"numbers by value", []map[string]string{{"rig": "10"}, {"rig": "2"}, {"rig": "1"}, {"rig": "11"}}, []string{"temp rig=1", "temp rig=2", "temp rig=10", "temp rig=11"}},
		{"numbers inside text", []map[string]string{{"rig": "r10"}, {"rig": "R2"}, {"rig": "r02b"}}, []string{"temp rig=R2", "temp rig=r02b", "temp rig=r10"}},
		// After equal digit runs, the string with nothing left sorts first, whatever its total length.
		{"padded numbers with suffixes", []map[string]string{{"rig": "2x"}, {"rig": "02a"}, {"rig": "002"}}, []string{"temp rig=002", "temp rig=02a", "temp rig=2x"}},
		{"padded numbers with suffixes reversed", []map[string]string{{"rig": "002"}, {"rig": "02a"}, {"rig": "2x"}}, []string{"temp rig=002", "temp rig=02a", "temp rig=2x"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var groups []computeapi.GroupedComputeNodeResponse
			for i, tags := range tt.groups {
				groups = append(groups, lttbGroup(tags, []int64{100}, []float64{float64(i)}))
			}
			var names []string
			for _, f := range transformFrames(t, groupedArm(groups...), NominalQueryModel{Channel: "temp", Aggregations: []string{AggLTTB}}) {
				names = append(names, f.Name)
			}
			if !slices.Equal(names, tt.want) {
				t.Errorf("frame names = %v, want %v", names, tt.want)
			}
		})
	}
}

func TestZeroGroupsReturnNoFrames(t *testing.T) {
	empty := createTestArrowMultiAggGrouped(nil, nil, map[string][]float64{"mean": {}}, nil, &testGrouping{})
	for name, response := range map[string]computeapi.ComputeNodeResponse{
		"table with tags and no rows": computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: empty}),
		"grouped arm without groups":  groupedArm(),
	} {
		t.Run(name, func(t *testing.T) {
			frames := transformFrames(t, response, NominalQueryModel{Channel: "temp", Aggregations: []string{AggMean}})
			if len(frames) != 0 {
				t.Fatalf("want no frames, got %v", frames)
			}
		})
	}
}

func TestMalformedGroupingFailsTheQuery(t *testing.T) {
	tests := []struct {
		name     string
		grouping testGrouping
		want     string
	}{
		{"tags not JSON", testGrouping{tags: slices.Repeat([]string{"site=a"}, 6)}, "not a JSON object of strings"},
		{"tags not an object", testGrouping{tags: slices.Repeat([]string{`["a"]`}, 6)}, "not a JSON object of strings"},
		{"tags with a non-string value", testGrouping{tags: slices.Repeat([]string{`{"site":1}`}, 6)}, "not a JSON object of strings"},
		{"tags null", testGrouping{tags: slices.Repeat([]string{`null`}, 6)}, "not a JSON object of strings"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plot := computeapi.ArrowPlot{ArrowBinary: groupedNumericFixture(&tt.grouping)}
			resp := newTestQueryExecution(&Datasource{}, nil).transformBatchResult(arrowResult(computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(plot)),
				NominalQueryModel{Channel: "temp", Aggregations: []string{AggMean, AggMax}})
			if resp.Error == nil || !strings.Contains(resp.Error.Error(), tt.want) {
				t.Fatalf("want error containing %q, got %v (frames %d)", tt.want, resp.Error, len(resp.Frames))
			}
		})
	}
}

// splitResponses builds the two shapes of a split result with n single-point groups, s{n-1} down to s0 in stream order.
func splitResponses(n int) map[string]computeapi.ComputeNodeResponse {
	serial := func(i int) string { return fmt.Sprintf("s%d", n-1-i) }
	var tags []string
	var times []int64
	var means []float64
	var groups []computeapi.GroupedComputeNodeResponse
	for i := 0; i < n; i++ {
		tags = append(tags, fmt.Sprintf(`{"serial":%q}`, serial(i)))
		times = append(times, 100)
		means = append(means, float64(i))
		groups = append(groups, lttbGroup(map[string]string{"serial": serial(i)}, []int64{100}, []float64{float64(i)}))
	}
	table := createTestArrowMultiAggGrouped(nil, times, map[string][]float64{"mean": means, "min": means, "max": means}, nil, &testGrouping{tags: tags})
	return map[string]computeapi.ComputeNodeResponse{
		"bucketed": computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: table}),
		"lttb":     groupedArm(groups...),
	}
}

func TestSplitGroupLimit(t *testing.T) {
	one := "Split by serial returned %d tag combinations. Showing the first 500. Add a filter to narrow the split."
	three := "Split by serial returned %d tag combinations. Showing the first 166, 498 series across 3 aggregations. Add a filter to narrow the split."
	tests := []struct {
		name       string
		groups     int
		fromAlert  bool
		aggs       []string
		wantGroups int
		wantNotice string // a format taking the group count, or empty for none
	}{
		{"above the limit", 501, false, []string{AggMean}, 500, one},
		{"at the limit", 500, false, []string{AggMean}, 500, ""},
		{"alert keeps every group", 501, true, []string{AggMean}, 501, ""},
		{"three aggregations above the limit", 167, false, []string{AggMean, AggMin, AggMax}, 166, three},
		{"three aggregations at the limit", 166, false, []string{AggMean, AggMin, AggMax}, 166, ""},
		{"three aggregations as an alert", 167, true, []string{AggMean, AggMin, AggMax}, 167, ""},
	}
	for _, shape := range []string{"bucketed", "lttb"} {
		for _, tt := range tests {
			if shape == "lttb" && len(tt.aggs) > 1 {
				continue
			}
			t.Run(shape+"/"+tt.name, func(t *testing.T) {
				qm := NominalQueryModel{Channel: "temp", SplitByTags: []string{"serial"}, Aggregations: tt.aggs, ExplicitAggregations: len(tt.aggs) > 1}
				if shape == "lttb" {
					qm.Aggregations = []string{AggLTTB}
				}
				exec := newTestQueryExecution(&Datasource{}, nil)
				exec.fromAlert = tt.fromAlert
				resp := exec.transformBatchResult(arrowResult(splitResponses(tt.groups)[shape]), qm)
				if resp.Error != nil {
					t.Fatal(resp.Error)
				}
				if want := tt.wantGroups * len(qm.Aggregations); len(resp.Frames) != want {
					t.Fatalf("got %d frames, want %d", len(resp.Frames), want)
				}
				if tt.wantGroups < tt.groups {
					last := resp.Frames[len(resp.Frames)-1].Fields[1].Labels["serial"]
					if want := fmt.Sprintf("s%d", tt.wantGroups-1); last != want {
						t.Errorf("last kept serial = %q, want %s", last, want)
					}
				}
				var got string
				if meta := resp.Frames[0].Meta; meta != nil && len(meta.Notices) > 0 {
					got = meta.Notices[0].Text
					if meta.Notices[0].Severity != data.NoticeSeverityWarning {
						t.Errorf("severity = %v, want warning", meta.Notices[0].Severity)
					}
				}
				want := ""
				if tt.wantNotice != "" {
					want = fmt.Sprintf(tt.wantNotice, tt.groups)
				}
				if got != want {
					t.Errorf("notice = %q, want %q", got, want)
				}
			})
		}
	}
}

func TestGroupsPastTheLimitAreNotDecoded(t *testing.T) {
	const groups = 5000
	tags := make([]string, groups)
	times := make([]int64, groups)
	for i := range tags {
		tags[i] = fmt.Sprintf(`{"serial":"s%d"}`, i)
		times[i] = 100
	}
	// Records of 1000 rows put the limit in the middle of the stream.
	table := createTestArrowMultiAggGrouped(nil, times, map[string][]float64{"mean": make([]float64, groups)}, nil,
		&testGrouping{tags: tags, dictionary: true, batchRows: slices.Repeat([]int64{1000}, 5)})
	specs := []aggColumnSpec{aggColumnSpecFromEnum(AggMean)}

	opened := 0
	decoded, total, err := decodeArrowGroups(table, func() batchDecoder {
		opened++
		return newNumericDecoder(specs)
	}, maxSplitSeries)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != maxSplitSeries || opened != maxSplitSeries || total != groups {
		t.Errorf("decoded %d groups with %d decoders, total %d; want %d groups, %d decoders, total %d", len(decoded), opened, total, maxSplitSeries, maxSplitSeries, groups)
	}
	serials := make([]string, len(decoded))
	for i, g := range decoded {
		serials[i] = g.Labels["serial"]
	}
	slices.SortFunc(serials, naturalCompare)
	if serials[0] != "s0" || serials[maxSplitSeries-1] != "s499" {
		t.Errorf("kept serials run from %s to %s, want s0 to s499", serials[0], serials[maxSplitSeries-1])
	}
}

// A capped query keeps the groups an uncapped one lists first, though the service orders groups by
// its own comparison of the tags JSON.
func TestCappedSplitKeepsTheFirstGroupsOfTheUncappedResult(t *testing.T) {
	var serials []string
	for i := 0; i < 600; i++ {
		serials = append(serials, fmt.Sprintf("SN%d", i), fmt.Sprintf("sn%d", i))
	}
	slices.Sort(serials) // byte order differs from natural order: SN10 < SN2, SN9 < sn0
	var tags []string
	var times []int64
	var values []float64
	var groups []computeapi.GroupedComputeNodeResponse
	for i, serial := range serials {
		tags = append(tags, fmt.Sprintf(`{"serial":%q}`, serial))
		times = append(times, 100)
		values = append(values, float64(i))
		groups = append(groups, lttbGroup(map[string]string{"serial": serial}, []int64{100}, []float64{float64(i)}))
	}
	table := createTestArrowMultiAggGrouped(nil, times, map[string][]float64{"mean": values}, nil, &testGrouping{tags: tags})
	shapes := map[string]struct {
		response computeapi.ComputeNodeResponse
		agg      string
	}{
		"bucketed": {computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: table}), AggMean},
		"lttb":     {groupedArm(groups...), AggLTTB},
	}
	for name, shape := range shapes {
		t.Run(name, func(t *testing.T) {
			qm := NominalQueryModel{Channel: "temp", SplitByTags: []string{"serial"}, Aggregations: []string{shape.agg}}
			names := func(fromAlert bool) []string {
				exec := newTestQueryExecution(&Datasource{}, nil)
				exec.fromAlert = fromAlert
				resp := exec.transformBatchResult(arrowResult(shape.response), qm)
				var out []string
				for _, f := range resp.Frames {
					out = append(out, f.Name)
				}
				return out
			}
			all, capped := names(true), names(false)
			if len(all) != len(serials) || !slices.Equal(capped, all[:maxSplitSeries]) {
				t.Errorf("capped frames = %v, want the first %d of %v", capped[:3], maxSplitSeries, all[:3])
			}
		})
	}
}

func TestLTTBResponsesPastTheLimitAreNotTransformed(t *testing.T) {
	var groups []computeapi.GroupedComputeNodeResponse
	for i := 0; i < maxSplitSeries; i++ {
		groups = append(groups, lttbGroup(map[string]string{"serial": fmt.Sprintf("s%d", i)}, []int64{100}, []float64{1}))
	}
	// This response is the last in label order, and would fail to decode if it were transformed.
	groups = append([]computeapi.GroupedComputeNodeResponse{{
		Grouping: computeapi.NewGroupingFromTagsWithValues(map[string]string{"serial": "s500"}),
		Response: computeapi.NewComputeNodeResponseFromArrowNumeric(computeapi.ArrowPlot{ArrowBinary: []byte("not arrow")}),
	}}, groups...)
	qm := NominalQueryModel{Channel: "temp", SplitByTags: []string{"serial"}, Aggregations: []string{AggLTTB}}
	frames := transformFrames(t, groupedArm(groups...), qm)
	if len(frames) != maxSplitSeries {
		t.Fatalf("got %d frames, want %d", len(frames), maxSplitSeries)
	}
	if n := frames[0].Meta.Notices; len(n) != 1 || !strings.Contains(n[0].Text, "returned 501 tag combinations") {
		t.Errorf("notices = %v, want one counting 501 groups", n)
	}
}
