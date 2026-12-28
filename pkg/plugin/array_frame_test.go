package plugin

import (
	"bytes"
	"context"
	"math"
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
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
)

var arrayBase = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

// createMockArrayComputeResult answers a whole-array query with one bucket per row, its last array
// sampled a second apart. A nil row is a null list.
func createMockArrayComputeResult[T float64 | string](rows ...[]T) computeapi.ComputeWithUnitsResult {
	binary, isEnum := createTestArrowArray(rows)
	plot := computeapi.NewArrowArrayPlotFromBucketedNumeric(computeapi.BucketedNumericArrayPlot{ArrowBinary: binary})
	if isEnum {
		plot = computeapi.NewArrowArrayPlotFromBucketedEnum(computeapi.BucketedEnumArrayPlot{ArrowBinary: binary})
	}
	return computeapi.ComputeWithUnitsResult{ComputeResult: computeapi.NewComputeNodeResultFromSuccess(computeapi.NewComputeNodeResponseFromArray(plot))}
}

// createTestArrowArray writes a bucketed array table, one record batch per argument, with rows
// numbered across batches.
func createTestArrowArray[T float64 | string](batches ...[][]T) (binary []byte, isEnum bool) {
	var zero T
	_, isEnum = any(zero).(string)
	item := arrow.DataType(arrow.PrimitiveTypes.Float64)
	if isEnum {
		item = arrow.BinaryTypes.String
	}
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "end_bucket_timestamp", Type: arrow.PrimitiveTypes.Int64},
		{Name: "last_value", Type: arrow.ListOf(item)},
		{Name: "last_timestamp", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	n := 0
	for _, rows := range batches {
		rb := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		ends, lists, lasts := rb.Field(0).(*array.Int64Builder), rb.Field(1).(*array.ListBuilder), rb.Field(2).(*array.Int64Builder)
		for _, row := range rows {
			at := arrayBase.Add(time.Duration(n) * time.Second).UnixNano()
			n++
			ends.Append(at + 500)
			lasts.Append(at)
			if row == nil {
				lists.AppendNull()
				continue
			}
			lists.Append(true)
			for _, v := range row {
				switch b := lists.ValueBuilder().(type) {
				case *array.Float64Builder:
					b.Append(any(v).(float64))
				case *array.StringBuilder:
					b.Append(any(v).(string))
				}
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
	return buf.Bytes(), isEnum
}

// arrayFieldValues reads a frame's fields after the time field as name, index label and values.
func arrayFieldValues(t *testing.T, frame *data.Frame) map[string][]any {
	t.Helper()
	got := map[string][]any{}
	for _, f := range frame.Fields[1:] {
		if f.Config == nil || f.Config.DisplayNameFromDS != f.Name {
			t.Errorf("field %s: DisplayNameFromDS = %+v, want the field name", f.Name, f.Config)
		}
		values := make([]any, f.Len())
		for i := range values {
			if v, ok := f.ConcreteAt(i); ok {
				values[i] = v
			}
		}
		got[f.Name+" "+f.Labels.String()] = values
	}
	return got
}

func TestWholeArrayFrames(t *testing.T) {
	tests := []struct {
		name     string
		dataType string
		result   computeapi.ComputeWithUnitsResult
		wantType data.FrameType
		want     map[string][]any
	}{
		{
			name:     "numbers, ragged and with a null array",
			dataType: ChannelDataTypeDoubleArray,
			result:   createMockArrayComputeResult([]float64{1, 2}, []float64{3}, nil, []float64{4, 5, 6}),
			wantType: data.FrameTypeTimeSeriesWide,
			want: map[string][]any{
				"joints[0] index=0": {1.0, 3.0, nil, 4.0},
				"joints[1] index=1": {2.0, nil, nil, 5.0},
				"joints[2] index=2": {nil, nil, nil, 6.0},
			},
		},
		{
			name:     "strings, ragged",
			dataType: ChannelDataTypeStringArray,
			result:   createMockArrayComputeResult([]string{"a"}, []string{"b", "c"}),
			wantType: data.FrameTypeTable,
			want: map[string][]any{
				"joints[0] index=0": {"a", "b"},
				"joints[1] index=1": {nil, "c"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qm := NominalQueryModel{Channel: "joints", ChannelDataType: tt.dataType, ArrayAllElements: true}
			resp := newTestQueryExecution(withCatalog(&Datasource{}), nil).transformBatchResult(tt.result, qm)
			if resp.Error != nil || len(resp.Frames) != 1 {
				t.Fatalf("error = %v, frames = %d; want one frame", resp.Error, len(resp.Frames))
			}
			frame := resp.Frames[0]
			if frame.Meta == nil || frame.Meta.Type != tt.wantType {
				t.Errorf("frame meta = %+v, want type %s", frame.Meta, tt.wantType)
			}
			// Each bucket is drawn at the time of its last array.
			if got := frame.Fields[0].At(1).(time.Time); !got.Equal(arrayBase.Add(time.Second)) {
				t.Errorf("second time = %v, want %v", got, arrayBase.Add(time.Second))
			}
			if got := arrayFieldValues(t, frame); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("fields = %v, want %v", got, tt.want)
			}
			if frame.Meta != nil && len(frame.Meta.Notices) > 0 {
				t.Errorf("unexpected notices %+v", frame.Meta.Notices)
			}
		})
	}
}

// Every element up to maxArrayElements is returned. An older array in the range that is longer is
// cut, with a warning.
func TestWholeArrayFramesCapElements(t *testing.T) {
	for _, tt := range []struct {
		name   string
		length int
		want   string
	}{
		{"at the limit", maxArrayElements, ""},
		{"past the limit", maxArrayElements + 50,
			"Showing the first 256 of 306 elements of channel `spectrum`. To read a later element, add a query that reads its index."},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := newTestQueryExecution(withCatalog(&Datasource{}), nil).transformBatchResult(
				createMockArrayComputeResult([]float64{1}, make([]float64, tt.length)),
				NominalQueryModel{Channel: "spectrum", ChannelDataType: ChannelDataTypeDoubleArray, ArrayAllElements: true})
			if resp.Error != nil || len(resp.Frames) != 1 {
				t.Fatalf("error = %v, frames = %d; want one frame", resp.Error, len(resp.Frames))
			}
			frame := resp.Frames[0]
			if last := frame.Fields[len(frame.Fields)-1].Name; len(frame.Fields)-1 != maxArrayElements || last != "spectrum[255]" {
				t.Errorf("element fields = %d, last %s; want %d, spectrum[255]", len(frame.Fields)-1, last, maxArrayElements)
			}
			var notices []string
			for _, n := range frame.Meta.Notices {
				notices = append(notices, n.Text)
			}
			if want := slices.DeleteFunc([]string{tt.want}, func(s string) bool { return s == "" }); !slices.Equal(notices, want) {
				t.Errorf("notices = %q, want %q", notices, want)
			}
		})
	}
}

// A whole-array result with nothing to show gets no frame, or the no-data notice when filters
// may explain it. Neither names an index.
func TestEmptyWholeArrayResult(t *testing.T) {
	filters := []TagFilter{{Key: "vehicle", Operator: "=", Values: []string{"a"}}}
	for _, tt := range []struct {
		name       string
		result     computeapi.ComputeWithUnitsResult
		tagFilters []TagFilter
		want       string
	}{
		{"no buckets", createMockArrayComputeResult[float64](), nil, ""},
		{"only empty arrays", createMockArrayComputeResult([]float64{}, []float64{}), nil, ""},
		{"no buckets with tag filters", createMockArrayComputeResult[float64](), filters,
			"No data for channel \"joints\" with the tag filters vehicle = a. Check the filters and the time range."},
	} {
		t.Run(tt.name, func(t *testing.T) {
			qm := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.test", Channel: "joints", ChannelDataType: ChannelDataTypeDoubleArray,
				ArrayAllElements: true, ArrayIndex: "7", TagFilters: tt.tagFilters}
			resp := newTestQueryExecution(withCatalog(&Datasource{}), nil).transformBatchResult(tt.result, qm)
			if resp.Error != nil {
				t.Fatal(resp.Error)
			}
			if tt.want == "" {
				if len(resp.Frames) != 0 {
					t.Errorf("frames = %v, want none", resp.Frames)
				}
				return
			}
			if len(resp.Frames) != 1 || len(resp.Frames[0].Meta.Notices) != 1 || resp.Frames[0].Meta.Notices[0].Text != tt.want {
				t.Errorf("frames = %+v, want one carrying %q", resp.Frames, tt.want)
			}
		})
	}
}

func TestDecodeArrayColumns(t *testing.T) {
	t.Run("continues columns across record batches", func(t *testing.T) {
		binary, _ := createTestArrowArray([][]float64{{1}}, [][]float64{{2, 3}})
		columns, err := decodeArrayColumns(binary, false)
		if err != nil {
			t.Fatal(err)
		}
		frames := arrayFrames(columns, false, NominalQueryModel{Channel: "joints"}, nullOnly)
		want := map[string][]any{"joints[0] index=0": {1.0, 2.0}, "joints[1] index=1": {nil, 3.0}}
		if got := arrayFieldValues(t, frames[0]); !reflect.DeepEqual(got, want) {
			t.Errorf("fields = %v, want %v", got, want)
		}
	})
	t.Run("rejects elements of the other type", func(t *testing.T) {
		binary, _ := createTestArrowArray([][]float64{{1}})
		_, err := decodeArrayColumns(binary, true)
		if err == nil || !strings.Contains(err.Error(), "unexpected Arrow array element type *array.Float64") {
			t.Errorf("error = %v, want an element type error", err)
		}
	})
}

// Element fields follow the request's nullability, like other numeric series.
func TestWholeArrayNullability(t *testing.T) {
	for _, tt := range []struct {
		name         string
		values       []float64
		nulls        nullability
		wantNullable bool
	}{
		{"complete, 13.4", []float64{1, 2}, nullOnly, false},
		{"complete, for expressions", []float64{1, 2}, forExpressions, true},
		{"NaN, before 13.4", []float64{math.NaN()}, nullOrNonFinite, true},
		{"NaN, 13.4", []float64{math.NaN()}, nullOnly, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			binary, _ := createTestArrowArray([][]float64{tt.values})
			columns, err := decodeArrayColumns(binary, false)
			if err != nil {
				t.Fatal(err)
			}
			frame := arrayFrames(columns, false, NominalQueryModel{Channel: "joints"}, tt.nulls)[0]
			for _, f := range frame.Fields[1:] {
				if f.Nullable() != tt.wantNullable {
					t.Errorf("%s nullable = %v, want %v", f.Name, f.Nullable(), tt.wantNullable)
				}
			}
		})
	}
}

// Before an All query runs, the latest array in its range must have at most maxArrayElements, for
// dashboards and alerts alike. The length is looked up once per channel and source.
func TestWholeArrayLengthCheck(t *testing.T) {
	for _, tt := range []struct {
		name      string
		length    int // negative for a range without a value
		fromAlert bool
		wantErr   string
	}{
		{"at the limit", maxArrayElements, false, ""},
		{"empty range", -1, false, ""},
		{"too long", 300, false, "All mode supports arrays of up to 256 elements. The latest value of `joints` has 300. Use Index to read specific elements."},
		{"too long, alert", 300, true, "All mode supports arrays of up to 256 elements. The latest value of `joints` has 300. Use Index to read specific elements."},
	} {
		t.Run(tt.name, func(t *testing.T) {
			service := &fakeComputeService{answer: answerArrays(tt.length, arrayOutcome([]float64{1, 2}))}
			ds := withComputeService(t, withCatalog(&Datasource{settings: testDatasourceSettings()}), service)
			saved := mustMarshal(NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "joints", ChannelDataType: ChannelDataTypeDoubleArray, ArrayAllElements: true})
			for range 2 {
				req := newQueryRequest([]backend.DataQuery{{RefID: "A", JSON: saved, TimeRange: backend.TimeRange{From: arrayBase, To: arrayBase.Add(time.Hour)}}})
				if tt.fromAlert {
					req.Headers = map[string]string{backend.FromAlertHeaderName: "true"}
				}
				resp, err := ds.QueryData(context.Background(), req)
				if err != nil {
					t.Fatal(err)
				}
				a := resp.Responses["A"]
				if tt.wantErr == "" && (a.Error != nil || len(a.Frames) != 1) {
					t.Errorf("response = %v, %d frames; want one frame", a.Error, len(a.Frames))
				}
				if tt.wantErr != "" && (a.Error == nil || a.Error.Error() != tt.wantErr || a.Status != backend.StatusBadRequest || a.ErrorSource != backend.ErrorSourceDownstream) {
					t.Errorf("response = %d %v, want a downstream 400 %q", a.Status, a.Error, tt.wantErr)
				}
			}
			wantBatches := 2
			if tt.wantErr != "" {
				wantBatches = 0
			}
			if samples, arrays := service.inputs(); len(samples) != 1 || len(arrays) != wantBatches {
				t.Errorf("length calls = %d, batches = %d; want 1 and %d", len(samples), len(arrays), wantBatches)
			}
		})
	}
}
