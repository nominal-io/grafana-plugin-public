package plugin

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/grafana/grafana-plugin-sdk-go/data/sqlutil"
)

const testRowLimit = 1_000_000

func sqlArrowStream(t testing.TB, schema *arrow.Schema, batches int, build func(*array.RecordBuilder)) []byte {
	t.Helper()
	var out bytes.Buffer
	writer := ipc.NewWriter(&out, ipc.WithSchema(schema), ipc.WithZstd())
	for range batches {
		builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		build(builder)
		record := builder.NewRecordBatch()
		if err := writer.Write(record); err != nil {
			t.Fatalf("writing Arrow batch: %v", err)
		}
		record.Release()
		builder.Release()
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("closing Arrow writer: %v", err)
	}
	return out.Bytes()
}

// arrowColumnsStream writes columns as a single-batch Arrow stream.
func arrowColumnsStream(t *testing.T, fields []arrow.Field, columns []arrow.Array) []byte {
	t.Helper()
	schema := arrow.NewSchema(fields, nil)
	record := array.NewRecordBatch(schema, columns, int64(columns[0].Len()))
	defer record.Release()
	var out bytes.Buffer
	writer := ipc.NewWriter(&out, ipc.WithSchema(schema), ipc.WithZstd())
	if err := writer.Write(record); err != nil {
		t.Fatalf("writing Arrow batch: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("closing Arrow writer: %v", err)
	}
	return out.Bytes()
}

func arrowArray(t *testing.T, dataType arrow.DataType, values string) arrow.Array {
	t.Helper()
	column, _, err := array.FromJSON(memory.DefaultAllocator, dataType, strings.NewReader(values))
	if err != nil {
		t.Fatalf("array.FromJSON(%s, %s) error = %v", dataType, values, err)
	}
	return column
}

func fieldValues(field *data.Field) []any {
	values := make([]any, field.Len())
	for i := range values {
		if v, ok := field.ConcreteAt(i); ok {
			values[i] = v
		}
	}
	return values
}

// decodeTable decodes r as a table result, which is always one frame.
func decodeTable(r io.Reader, rowLimit int64) (*data.Frame, error) {
	frames, err := frameFromArrowStream(io.NopCloser(r), "A", rowLimit, sqlutil.FormatOptionTable, nullOrNonFinite)
	if err != nil {
		return nil, err
	}
	return frames[0], nil
}

func TestFrameFromArrowStreamColumnTypes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		field    arrow.Field
		column   func(t *testing.T) arrow.Array
		wantType data.FieldType
		want     []any
	}{
		{
			name:  "microsecond timestamp",
			field: arrow.Field{Name: "c", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
			column: func(t *testing.T) arrow.Array {
				return arrowArray(t, &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, `[1700000000500000]`)
			},
			wantType: data.FieldTypeTime,
			want:     []any{time.Unix(1700000000, 500000000).UTC()},
		},
		{
			name:  "nanosecond timestamp",
			field: arrow.Field{Name: "c", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}},
			column: func(t *testing.T) arrow.Array {
				return arrowArray(t, &arrow.TimestampType{Unit: arrow.Nanosecond}, `[1700000000123456789]`)
			},
			wantType: data.FieldTypeTime,
			want:     []any{time.Unix(1700000000, 123456789).UTC()},
		},
		{
			name:  "date",
			field: arrow.Field{Name: "c", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
			column: func(t *testing.T) arrow.Array {
				return arrowArray(t, arrow.FixedWidthTypes.Date32, `["2024-01-02", null]`)
			},
			wantType: data.FieldTypeNullableTime,
			want:     []any{time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC), nil},
		},
		{
			name:     "float with NaN",
			field:    arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Float64},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.PrimitiveTypes.Float64, `[1.5, "NaN"]`) },
			wantType: data.FieldTypeNullableFloat64,
			want:     []any{1.5, math.NaN()},
		},
		{
			name:     "float32 with NaN",
			field:    arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Float32},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.PrimitiveTypes.Float32, `["NaN", 2]`) },
			wantType: data.FieldTypeNullableFloat32,
			want:     []any{float32(math.NaN()), float32(2)},
		},
		{
			name:     "float with +Inf",
			field:    arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Float64},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.PrimitiveTypes.Float64, `[1.5, "+Inf"]`) },
			wantType: data.FieldTypeNullableFloat64,
			want:     []any{1.5, math.Inf(1)},
		},
		{
			name:     "float32 with -Inf",
			field:    arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Float32},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.PrimitiveTypes.Float32, `["-Inf", 2]`) },
			wantType: data.FieldTypeNullableFloat32,
			want:     []any{float32(math.Inf(-1)), float32(2)},
		},
		{
			name:     "nullable float",
			field:    arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.PrimitiveTypes.Float32, `[1.5, null]`) },
			wantType: data.FieldTypeNullableFloat32,
			want:     []any{float32(1.5), nil},
		},
		{
			name:     "nullable float without nulls",
			field:    arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.PrimitiveTypes.Float64, `[1.5, 2]`) },
			wantType: data.FieldTypeFloat64,
			want:     []any{1.5, 2.0},
		},
		{
			name:  "decimal",
			field: arrow.Field{Name: "c", Type: &arrow.Decimal128Type{Precision: 10, Scale: 2}},
			column: func(t *testing.T) arrow.Array {
				return arrowArray(t, &arrow.Decimal128Type{Precision: 10, Scale: 2}, `["1.25"]`)
			},
			wantType: data.FieldTypeFloat64,
			want:     []any{1.25},
		},
		{
			name:  "wide decimal",
			field: arrow.Field{Name: "c", Type: &arrow.Decimal256Type{Precision: 40, Scale: 1}},
			column: func(t *testing.T) arrow.Array {
				return arrowArray(t, &arrow.Decimal256Type{Precision: 40, Scale: 1}, `["-3.5"]`)
			},
			wantType: data.FieldTypeFloat64,
			want:     []any{-3.5},
		},
		{
			name:     "signed integer",
			field:    arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Int32},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.PrimitiveTypes.Int32, `[-7]`) },
			wantType: data.FieldTypeInt32,
			want:     []any{int32(-7)},
		},
		{
			name:  "unsigned integer",
			field: arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
			column: func(t *testing.T) arrow.Array {
				return arrowArray(t, arrow.PrimitiveTypes.Uint64, `[18446744073709551615, null]`)
			},
			wantType: data.FieldTypeNullableUint64,
			want:     []any{uint64(18446744073709551615), nil},
		},
		{
			name:     "nullable string",
			field:    arrow.Field{Name: "c", Type: arrow.BinaryTypes.String, Nullable: true},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.BinaryTypes.String, `["a", null]`) },
			wantType: data.FieldTypeNullableString,
			want:     []any{"a", nil},
		},
		{
			name:     "bool",
			field:    arrow.Field{Name: "c", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.FixedWidthTypes.Boolean, `[true, null]`) },
			wantType: data.FieldTypeNullableBool,
			want:     []any{true, nil},
		},
		{
			name:     "binary",
			field:    arrow.Field{Name: "c", Type: arrow.BinaryTypes.Binary, Nullable: true},
			column:   func(t *testing.T) arrow.Array { return arrowArray(t, arrow.BinaryTypes.Binary, `["YQ==", null]`) },
			wantType: data.FieldTypeNullableString,
			want:     []any{"YQ==", nil},
		},
		{
			name:  "map",
			field: arrow.Field{Name: "tags", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String), Nullable: true},
			column: func(t *testing.T) arrow.Array {
				return arrowArray(t, arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String),
					`[[{"key": "unit", "value": "C"}, {"key": "sensor", "value": "imu"}], [], null]`)
			},
			wantType: data.FieldTypeNullableString,
			want:     []any{"unit=C, sensor=imu", "", nil},
		},
		{
			name:  "map with separators in its entries",
			field: arrow.Field{Name: "tags", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)},
			column: func(t *testing.T) arrow.Array {
				return arrowArray(t, arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String),
					`[[{"key": "a", "value": "b, c=d"}], [{"key": "a", "value": "b"}, {"key": "c", "value": "d"}], [{"key": "a=b", "value": "c"}], [{"key": "a", "value": null}], [{"key": "a", "value": "null"}], [{"key": "a", "value": ""}], [{"key": "url", "value": "http://h:80/x"}], [{"key": "a", "value": "x;y&{z}"}], [{"key": "a", "value": "it's"}], [{"key": "a", "value": "C:\\t \"q\""}], [{"key": "a", "value": "l1\nl2\tb"}]]`)
			},
			wantType: data.FieldTypeString,
			want: []any{`a="b, c=d"`, "a=b, c=d", `"a=b"=c`, "a=null", `a="null"`, `a=""`,
				`url="http://h:80/x"`, `a="x;y&{z}"`, `a="it's"`, `a="C:\\t \"q\""`, "a=\"l1\nl2\tb\""},
		},
		{
			name:     "null type",
			field:    arrow.Field{Name: "c", Type: arrow.Null, Nullable: true},
			column:   func(t *testing.T) arrow.Array { return array.NewNull(2) },
			wantType: data.FieldTypeNullableString,
			want:     []any{nil, nil},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame, err := decodeTable(bytes.NewReader(arrowColumnsStream(t, []arrow.Field{tc.field}, []arrow.Array{tc.column(t)})), testRowLimit)
			if err != nil {
				t.Fatalf("frameFromArrowStream() error = %v", err)
			}
			field := frame.Fields[0]
			if field.Type() != tc.wantType {
				t.Errorf("field type = %s, want %s", field.Type(), tc.wantType)
			}
			if got := fieldValues(field); !equalValues(got, tc.want) {
				t.Errorf("values = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func isNaN(v any) bool {
	switch f := v.(type) {
	case float64:
		return math.IsNaN(f)
	case float32:
		return f != f
	}
	return false
}

func equalValues(got, want []any) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if gotTime, ok := got[i].(time.Time); ok {
			wantTime, ok := want[i].(time.Time)
			if !ok || !gotTime.Equal(wantTime) {
				return false
			}
			continue
		}
		if isNaN(got[i]) && isNaN(want[i]) {
			continue
		}
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestFrameFromArrowStreamConcatenatesBatches(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	values := [][]int64{{1, 2}, {3}, {4, 5}}
	valid := [][]bool{{true, false}, {true}, {false, true}}
	batch := 0
	stream := sqlArrowStream(t, schema, len(values), func(b *array.RecordBuilder) {
		b.Field(0).(*array.Int64Builder).AppendValues(values[batch], valid[batch])
		batch++
	})
	frame, err := decodeTable(bytes.NewReader(stream), testRowLimit)
	if err != nil {
		t.Fatalf("frameFromArrowStream() error = %v", err)
	}
	if got, want := fieldValues(frame.Fields[0]), []any{int64(1), nil, int64(3), nil, int64(5)}; !equalValues(got, want) {
		t.Errorf("values = %v, want %v", got, want)
	}
	if len(frame.Meta.Notices) != 0 {
		t.Errorf("frame notices = %+v, want none", frame.Meta.Notices)
	}
}

func TestFrameFromArrowStreamNullabilityFollowsAllBatches(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Float64, Nullable: true}}, nil)
	for name, tc := range map[string]struct {
		lastValid []bool
		want      data.FieldType
	}{
		"null in the last batch": {[]bool{true, false}, data.FieldTypeNullableFloat64},
		"no nulls":               {nil, data.FieldTypeFloat64},
	} {
		t.Run(name, func(t *testing.T) {
			batch := 0
			stream := sqlArrowStream(t, schema, 2, func(b *array.RecordBuilder) {
				var valid []bool
				if batch == 1 {
					valid = tc.lastValid
				}
				b.Field(0).(*array.Float64Builder).AppendValues([]float64{1, 2}, valid)
				batch++
			})
			frame, err := decodeTable(bytes.NewReader(stream), testRowLimit)
			if err != nil {
				t.Fatalf("decodeTable() error = %v", err)
			}
			if got := frame.Fields[0].Type(); got != tc.want {
				t.Errorf("field type = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestFrameFromArrowStreamLimitsRows(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	next := int64(0)
	stream := sqlArrowStream(t, schema, 3, func(b *array.RecordBuilder) {
		b.Field(0).(*array.Int64Builder).AppendValues([]int64{next + 1, next + 2}, nil)
		next += 2
	})
	for _, tc := range []struct {
		name      string
		limit     int64
		want      []any
		truncated bool
	}{
		{name: "within a batch", limit: 3, want: []any{int64(1), int64(2), int64(3)}, truncated: true},
		{name: "at a batch boundary", limit: 4, want: []any{int64(1), int64(2), int64(3), int64(4)}, truncated: true},
		{name: "whole stream", limit: 6, want: []any{int64(1), int64(2), int64(3), int64(4), int64(5), int64(6)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame, err := decodeTable(bytes.NewReader(stream), tc.limit)
			if err != nil {
				t.Fatalf("frameFromArrowStream() error = %v", err)
			}
			if got := fieldValues(frame.Fields[0]); !equalValues(got, tc.want) {
				t.Errorf("values = %v, want %v", got, tc.want)
			}
			notice := fmt.Sprintf("Results have been limited to %d rows", tc.limit)
			truncated := frame.Meta != nil && len(frame.Meta.Notices) == 1 && strings.HasPrefix(frame.Meta.Notices[0].Text, notice)
			if truncated != tc.truncated {
				t.Errorf("frame meta = %+v, want row-limit notice %v", frame.Meta, tc.truncated)
			}
		})
	}
}

func TestFrameFromArrowStreamEmptyResponse(t *testing.T) {
	_, err := decodeTable(bytes.NewReader(nil), testRowLimit)
	if err == nil || err.Error() != "SQL response was empty" {
		t.Fatalf("frameFromArrowStream() error = %v, want %q", err, "SQL response was empty")
	}
}

func TestFrameFromArrowStreamSchemaOnly(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Float64}}, nil)
	frame, err := decodeTable(bytes.NewReader(sqlArrowStream(t, schema, 0, nil)), testRowLimit)
	if err != nil || frame.Rows() != 0 || len(frame.Fields) != 1 {
		t.Fatalf("frameFromArrowStream() = %d fields, %d rows, %v; want 1 field, 0 rows", len(frame.Fields), frame.Rows(), err)
	}
	if field := frame.Fields[0]; field.Name != "v" || field.Type() != data.FieldTypeFloat64 {
		t.Errorf("field = %s %s, want v %s", field.Name, field.Type(), data.FieldTypeFloat64)
	}
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

func TestFrameFromArrowStreamReportsErrorAfterLastBatch(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	stream := sqlArrowStream(t, schema, 1, func(b *array.RecordBuilder) { b.Field(0).(*array.Int64Builder).Append(1) })
	failure := errors.New("query failed after the last batch")
	_, err := decodeTable(io.MultiReader(bytes.NewReader(stream), failingReader{failure}), testRowLimit)
	if !errors.Is(err, failure) {
		t.Fatalf("frameFromArrowStream() error = %v, want %v", err, failure)
	}
}

func TestShapeSQLFrameSplitsSeries(t *testing.T) {
	at := func(s int) time.Time { return time.Unix(1700000000+int64(s), 0).UTC() }
	frame := data.NewFrame("A",
		data.NewField("time", nil, []time.Time{at(1), at(0), at(2), at(0)}),
		data.NewField("channel", nil, []string{"b", "a", "a", "b"}),
		data.NewField("avg", nil, []*float64{new(2.0), new(1.0), nil, new(4.0)}),
		data.NewField("max", nil, []int64{20, 10, 30, 40}),
	)
	frame.Meta = &data.FrameMeta{ExecutedQueryString: "SELECT ..."}
	frames, err := shapeSQLFrame(frame, nil, nullOrNonFinite)
	if err != nil {
		t.Fatalf("shapeSQLFrame() error = %v", err)
	}
	want := []struct {
		name, channel, display string
		times                  []any
		values                 []any
		typ                    data.FieldType
	}{
		{"avg", "a", "avg a", []any{at(0), at(2)}, []any{1.0, nil}, data.FieldTypeNullableFloat64},
		{"avg", "b", "avg b", []any{at(0), at(1)}, []any{4.0, 2.0}, data.FieldTypeFloat64},
		{"max", "a", "max a", []any{at(0), at(2)}, []any{int64(10), int64(30)}, data.FieldTypeInt64},
		{"max", "b", "max b", []any{at(0), at(1)}, []any{int64(40), int64(20)}, data.FieldTypeInt64},
	}
	if len(frames) != len(want) {
		t.Fatalf("got %d frames, want %d", len(frames), len(want))
	}
	for i, w := range want {
		f := frames[i]
		if f.Meta.Type != data.FrameTypeTimeSeriesMulti || f.Meta.ExecutedQueryString != "SELECT ..." {
			t.Errorf("frame %d meta = %+v, want a multi-frame series with the input's query", i, f.Meta)
		}
		value := f.Fields[1]
		if value.Name != w.name || value.Labels["channel"] != w.channel || value.Labels["column"] != w.name {
			t.Errorf("frame %d = %s%v, want %s{channel=%s, column=%s}", i, value.Name, value.Labels, w.name, w.channel, w.name)
		}
		if value.Config == nil || value.Config.DisplayNameFromDS != w.display {
			t.Errorf("frame %d display name = %+v, want %q", i, value.Config, w.display)
		}
		if got := fieldValues(f.Fields[0]); !equalValues(got, w.times) {
			t.Errorf("frame %d times = %v, want %v", i, got, w.times)
		}
		if got := fieldValues(value); !equalValues(got, w.values) {
			t.Errorf("frame %d values = %v, want %v", i, got, w.values)
		}
		if value.Type() != w.typ {
			t.Errorf("frame %d value type = %s, want %s", i, value.Type(), w.typ)
		}
	}
}

func TestShapeSQLFrameKeepsValueTypes(t *testing.T) {
	at := []time.Time{time.Unix(1700000000, 0).UTC(), time.Unix(1700000001, 0).UTC()}
	for _, values := range []any{
		[]int8{1, 2}, []int16{1, 2}, []int32{1, 2}, []int64{1, 2},
		[]uint8{1, 2}, []uint16{1, 2}, []uint32{1, 2}, []uint64{1, 2},
		[]float32{1, 2}, []float64{1, 2}, []string{"on", "off"},
	} {
		column := data.NewField("value", nil, values)
		t.Run(column.Type().String(), func(t *testing.T) {
			frames, err := shapeSQLFrame(data.NewFrame("A", data.NewField("time", nil, at), column), nil, nullOrNonFinite)
			if err != nil || len(frames) != 1 {
				t.Fatalf("shapeSQLFrame() = %d frames, %v; want 1", len(frames), err)
			}
			got := frames[0].Fields[1]
			if got.Type() != column.Type() {
				t.Errorf("value type = %s, want %s", got.Type(), column.Type())
			}
			if !equalValues(fieldValues(got), fieldValues(column)) {
				t.Errorf("values = %v, want %v", fieldValues(got), fieldValues(column))
			}
		})
	}
}

func TestShapeSQLFrameDecidesNullabilityPerSeries(t *testing.T) {
	at := func(s int) time.Time { return time.Unix(1700000000+int64(s), 0).UTC() }
	nan := math.NaN()
	for _, tc := range []struct {
		name   string
		values any
		want   map[string]data.FieldType
	}{
		{"null in one series", []*float64{new(1.0), nil, new(3.0), new(4.0)},
			map[string]data.FieldType{"a": data.FieldTypeNullableFloat64, "b": data.FieldTypeFloat64}},
		{"nan in one series", []*float64{new(1.0), new(nan), new(3.0), new(4.0)},
			map[string]data.FieldType{"a": data.FieldTypeNullableFloat64, "b": data.FieldTypeFloat64}},
		{"nan in one float32 series", []*float32{new(float32(1)), new(float32(nan)), new(float32(3)), new(float32(4))},
			map[string]data.FieldType{"a": data.FieldTypeNullableFloat32, "b": data.FieldTypeFloat32}},
		{"inf in one series", []*float64{new(1.0), new(math.Inf(1)), new(3.0), new(4.0)},
			map[string]data.FieldType{"a": data.FieldTypeNullableFloat64, "b": data.FieldTypeFloat64}},
		{"null in one bool series", []*bool{new(true), nil, new(false), new(true)},
			map[string]data.FieldType{"a": data.FieldTypeNullableBool, "b": data.FieldTypeBool}},
		{"no nulls", []*int64{new(int64(1)), new(int64(2)), new(int64(3)), new(int64(4))},
			map[string]data.FieldType{"a": data.FieldTypeInt64, "b": data.FieldTypeInt64}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frames, err := shapeSQLFrame(data.NewFrame("A",
				data.NewField("time", nil, []time.Time{at(0), at(1), at(2), at(3)}),
				data.NewField("channel", nil, []string{"a", "a", "b", "b"}),
				data.NewField("value", nil, tc.values),
			), []any{nil, nil, tc.values}, nullOrNonFinite)
			if err != nil || len(frames) != len(tc.want) {
				t.Fatalf("shapeSQLFrame() = %d frames, %v; want %d", len(frames), err, len(tc.want))
			}
			for _, f := range frames {
				value := f.Fields[1]
				if got, want := value.Type(), tc.want[value.Labels["channel"]]; got != want {
					t.Errorf("series %s type = %s, want %s", value.Labels["channel"], got, want)
				}
			}
		})
	}
}

func TestShapeSQLFrameNamesSeriesByLabels(t *testing.T) {
	labels := []*data.Field{data.NewField("channel", nil, []string{"a"}), data.NewField("vehicle", nil, []string{"car-1"})}
	nullLabels := []*data.Field{data.NewField("channel", nil, []*string{nil}), data.NewField("vehicle", nil, []*string{nil})}
	for _, tc := range []struct {
		column string
		labels []*data.Field
		want   string // "" when Grafana names the series
	}{
		{"value", labels, "a car-1"},
		{"Value", labels, "a car-1"},
		{"avg_temp", labels, "avg_temp a car-1"},
		{"avg_temp", nil, ""},
		{"avg_temp", nullLabels, ""},
	} {
		fields := []*data.Field{data.NewField("time", nil, []time.Time{time.Unix(1700000000, 0).UTC()})}
		fields = append(append(fields, tc.labels...), data.NewField(tc.column, nil, []float64{1}))
		frames, err := shapeSQLFrame(data.NewFrame("A", fields...), nil, nullOrNonFinite)
		if err != nil || len(frames) != 1 {
			t.Fatalf("%s with %d labels: shapeSQLFrame() = %d frames, %v; want 1", tc.column, len(tc.labels), len(frames), err)
		}
		var got string
		if config := frames[0].Fields[1].Config; config != nil {
			got = config.DisplayNameFromDS
		}
		if got != tc.want {
			t.Errorf("%s with %d labels: display name = %q, want %q", tc.column, len(tc.labels), got, tc.want)
		}
	}
}

func TestShapeSQLFramePicksValueColumn(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	for name, tc := range map[string]struct {
		fields []*data.Field // the columns after time, two rows each
		want   []string      // each series as name{labels} [values]
		typed  bool          // typed as numeric and bool series are; string series prefer a State timeline instead
	}{
		"string value before its label": {
			[]*data.Field{data.NewField("value", nil, []string{"on", "off"}), data.NewField("channel", nil, []string{"b", "a"})},
			[]string{"value{channel=a} [off]", "value{channel=b} [on]"},
			false,
		},
		"string Value in another case": {
			[]*data.Field{data.NewField("Value", nil, []string{"on", "off"}), data.NewField("channel", nil, []string{"b", "a"})},
			[]string{"Value{channel=a} [off]", "Value{channel=b} [on]"},
			false,
		},
		"bool value": {
			[]*data.Field{data.NewField("value", nil, []bool{true, false}), data.NewField("channel", nil, []string{"b", "a"})},
			[]string{"value{channel=a} [false]", "value{channel=b} [true]"},
			true,
		},
		"numeric column with a string value": {
			[]*data.Field{data.NewField("value", nil, []string{"x", "x"}), data.NewField("max", nil, []float64{1, 2})},
			[]string{"max{value=x} [1 2]"},
			true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			frame := data.NewFrame("A", append([]*data.Field{data.NewField("time", nil, []time.Time{ts, ts})}, tc.fields...)...)
			frames, err := shapeSQLFrame(frame, nil, nullOrNonFinite)
			if err != nil {
				t.Fatalf("shapeSQLFrame() error = %v", err)
			}
			var got []string
			for _, f := range frames {
				value := f.Fields[1]
				got = append(got, fmt.Sprintf("%s{%s} %v", value.Name, value.Labels, fieldValues(value)))
				if typed, timeline := f.Meta.Type == data.FrameTypeTimeSeriesMulti, f.Meta.PreferredVisualizationPluginID == "state-timeline"; typed != tc.typed || timeline == tc.typed {
					t.Errorf("series %s typed, prefers a State timeline = %v, %v; want %v, %v", value.Name, typed, timeline, tc.typed, !tc.typed)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("series = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestShapeSQLFrameSortsByTime(t *testing.T) {
	early := time.Unix(1700000000, 0).UTC()
	late := early.Add(time.Second)
	for name, times := range map[string]any{
		"time":          []time.Time{late, early, late},
		"nullable time": []*time.Time{&late, &early, &late},
	} {
		t.Run(name, func(t *testing.T) {
			frame := data.NewFrame("A", data.NewField("time", nil, times), data.NewField("value", nil, []float64{2, 1, 3}))
			frames, err := shapeSQLFrame(frame, nil, nullOrNonFinite)
			if err != nil || len(frames) != 1 {
				t.Fatalf("shapeSQLFrame() = %d frames, %v; want 1 frame", len(frames), err)
			}
			if got, want := fieldValues(frames[0].Fields[0]), []any{early, late, late}; !equalValues(got, want) {
				t.Errorf("times = %v, want %v", got, want)
			}
			if got, want := fieldValues(frames[0].Fields[1]), []any{1.0, 2.0, 3.0}; !equalValues(got, want) {
				t.Errorf("values = %v, want %v with rows at equal times kept in order", got, want)
			}
		})
	}
}

func TestShapeSQLFrameWithoutTimeSeriesColumns(t *testing.T) {
	frame := data.NewFrame("A", data.NewField("time", nil, []time.Time{time.Unix(0, 0)}), data.NewField("channel", nil, []string{"a"}))
	frames, err := shapeSQLFrame(frame, nil, nullOrNonFinite)
	if err != nil || len(frames) != 1 || frames[0] != frame {
		t.Fatalf("shapeSQLFrame() = %v, %v; want the input frame", frames, err)
	}
	if frame.Meta == nil || len(frame.Meta.Notices) != 1 || !strings.Contains(frame.Meta.Notices[0].Text, "numeric column") {
		t.Errorf("frame meta = %+v, want a notice that a numeric column is needed", frame.Meta)
	}
}

func TestShapeSQLFrameLeavesOutColumnsThatAreNotNumbers(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	t.Run("with a numeric column", func(t *testing.T) {
		frame := data.NewFrame("A", data.NewField("time", nil, []time.Time{ts}), data.NewField("first_ts", nil, []time.Time{ts}), data.NewField("value", nil, []float64{1}))
		frames, err := shapeSQLFrame(frame, nil, nullOrNonFinite)
		if err != nil || len(frames) != 1 || frames[0].Fields[1].Name != "value" {
			t.Fatalf("shapeSQLFrame() = %v, %v; want one value series", frames, err)
		}
		if notices := frames[0].Meta.Notices; len(notices) != 1 || !strings.HasSuffix(notices[0].Text, "neither numbers nor labels: first_ts") {
			t.Errorf("notices = %+v, want one naming first_ts", notices)
		}
		if _, ok := frames[0].Fields[1].Labels["column"]; ok {
			t.Errorf("labels = %v, want no column label for a single value column", frames[0].Fields[1].Labels)
		}
	})
	t.Run("without one", func(t *testing.T) {
		frame := data.NewFrame("A", data.NewField("time", nil, []time.Time{ts}), data.NewField("first_ts", nil, []time.Time{ts}))
		frames, err := shapeSQLFrame(frame, nil, nullOrNonFinite)
		if err != nil || len(frames) != 1 || frames[0] != frame {
			t.Errorf("shapeSQLFrame() = %v, %v; want the input frame", frames, err)
		}
	})
}

func TestShapeSQLFrameGivesValueColumnsUniqueLabels(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	frame := data.NewFrame("A", data.NewField("time", nil, []time.Time{ts}), data.NewField("min", nil, []float64{1}), data.NewField("max", nil, []float64{2}))
	frames, err := shapeSQLFrame(frame, nil, nullOrNonFinite)
	if err != nil || len(frames) != 2 {
		t.Fatalf("shapeSQLFrame() = %d frames, %v; want 2", len(frames), err)
	}
	for i, want := range []string{"min", "max"} {
		value := frames[i].Fields[1]
		if value.Labels.String() != "column="+want || value.Config.DisplayNameFromDS != want {
			t.Errorf("frame %d labels, display name = %v, %q; want column=%s, %q", i, value.Labels, value.Config.DisplayNameFromDS, want, want)
		}
	}
}

func TestShapeSQLFrameReturnsNoDataForEmptyTimeSeries(t *testing.T) {
	frame := data.NewFrame("A", data.NewField("time", nil, []time.Time{}), data.NewField("channel", nil, []string{}), data.NewField("value", nil, []float64{}))
	frame.Meta = &data.FrameMeta{ExecutedQueryString: "SELECT ..."}
	frames, err := shapeSQLFrame(frame, nil, nullOrNonFinite)
	if err != nil || len(frames) != 1 {
		t.Fatalf("shapeSQLFrame() = %d frames, %v; want 1", len(frames), err)
	}
	// The dataplane's no-data response: a single typed frame without fields.
	empty := frames[0]
	if len(empty.Fields) != 0 || empty.Meta.Type != data.FrameTypeTimeSeriesMulti || empty.Meta.TypeVersion != (data.FrameTypeVersion{0, 1}) || empty.Meta.ExecutedQueryString != "SELECT ..." {
		t.Errorf("frame = %d fields, meta %+v; want no fields and a typed meta with the query", len(empty.Fields), empty.Meta)
	}
}

func TestShapeSQLFrameTreatsNullLabelsAsEmpty(t *testing.T) {
	at := func(s int) time.Time { return time.Unix(1700000000+int64(s), 0).UTC() }
	type series struct {
		value  string // the label value the series is keyed by
		values []any  // that series's row values, in order
	}
	for name, tc := range map[string]struct {
		frame *data.Frame
		label string // the label field's name
		want  []series
	}{
		"string label": {
			frame: data.NewFrame("A",
				data.NewField("time", nil, []time.Time{at(0), at(1), at(2)}),
				data.NewField("channel", nil, []*string{nil, new(""), new("a")}),
				data.NewField("value", nil, []float64{1, 2, 3}),
			),
			label: "channel",
			want:  []series{{"", []any{1.0, 2.0}}, {"a", []any{3.0}}},
		},
		"bool label": {
			frame: data.NewFrame("A",
				data.NewField("time", nil, []time.Time{at(0), at(1), at(2)}),
				data.NewField("flag", nil, []*bool{nil, new(false), new(true)}),
				data.NewField("value", nil, []float64{1, 2, 3}),
			),
			label: "flag",
			want:  []series{{"false", []any{1.0, 2.0}}, {"true", []any{3.0}}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			frames, err := shapeSQLFrame(tc.frame, nil, nullOrNonFinite)
			if err != nil {
				t.Fatalf("shapeSQLFrame() error = %v", err)
			}
			if len(frames) != len(tc.want) {
				t.Fatalf("got %d frames, want %d", len(frames), len(tc.want))
			}
			for i, w := range tc.want {
				value := frames[i].Fields[1]
				if value.Labels[tc.label] != w.value {
					t.Errorf("frame %d label %s = %q, want %q", i, tc.label, value.Labels[tc.label], w.value)
				}
				if got := fieldValues(value); !equalValues(got, w.values) {
					t.Errorf("frame %d values = %v, want %v", i, got, w.values)
				}
			}
		})
	}
}

func BenchmarkFrameFromArrowStream(b *testing.B) {
	// 1M rows in batches about the size ClickHouse sends.
	const batches, batchRows = 16, 62_500
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}},
		{Name: "channel", Type: arrow.BinaryTypes.String},
		{Name: "value", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "tags", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)},
	}, nil)
	row := 0
	stream := sqlArrowStream(b, schema, batches, func(rb *array.RecordBuilder) {
		ts := rb.Field(0).(*array.TimestampBuilder)
		channel := rb.Field(1).(*array.StringBuilder)
		value := rb.Field(2).(*array.Float64Builder)
		tags := rb.Field(3).(*array.MapBuilder)
		keys, items := tags.KeyBuilder().(*array.StringBuilder), tags.ItemBuilder().(*array.StringBuilder)
		for range batchRows {
			ts.Append(arrow.Timestamp(1700000000000000000 + int64(row)))
			channel.Append("x")
			value.Append(float64(row))
			tags.Append(true)
			keys.AppendValues([]string{"vehicle", "env"}, nil)
			items.AppendValues([]string{"car-1", "prod"}, nil)
			row++
		}
	})
	b.ReportAllocs()
	for b.Loop() {
		if _, err := decodeTable(bytes.NewReader(stream), testRowLimit); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkShapeSQLFrame(b *testing.B) {
	// 1M rows from 10 channels that each sample at their own times, as raw telemetry does.
	const rows, channels = 1_000_000, 10
	times := make([]time.Time, rows)
	names := make([]string, rows)
	values := make([]*float64, rows)
	for i := range rows {
		times[i] = time.Unix(1700000000, int64(i)*1000).UTC()
		names[i] = fmt.Sprintf("channel_%d", i%channels)
		values[i] = new(float64(i))
	}
	frame := data.NewFrame("A", data.NewField("time", nil, times), data.NewField("channel", nil, names), data.NewField("value", nil, values))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := shapeSQLFrame(frame, []any{times, names, values}, nullOrNonFinite); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkShapeSQLFrameSingle(b *testing.B) {
	const rows = 1_000_000
	times := make([]time.Time, rows)
	values := make([]float64, rows)
	for i := range rows {
		times[i] = time.Unix(1700000000, int64(i)*1000).UTC()
		values[i] = float64(i)
	}
	b.ReportAllocs()
	for b.Loop() {
		// The table frame is built per iteration, as in a query, because shaping may keep its fields.
		frame := data.NewFrame("A", data.NewField("time", nil, times), data.NewField("value", nil, values))
		if _, err := shapeSQLFrame(frame, []any{times, values}, nullOrNonFinite); err != nil {
			b.Fatal(err)
		}
	}
}

func TestWholeSeriesKeepsColumns(t *testing.T) {
	t0 := time.Unix(1700000000, 0).UTC()
	sorted, unsorted := []time.Time{t0, t0.Add(time.Second)}, []time.Time{t0.Add(time.Second), t0}
	nan := []float64{1, math.NaN()}
	for name, tc := range map[string]struct {
		times    []time.Time
		values   []float64
		nulls    nullability
		kept     bool
		wantType data.FieldType
	}{
		"sorted":                  {sorted, []float64{1, 2}, nullOrNonFinite, true, data.FieldTypeFloat64},
		"unsorted":                {unsorted, []float64{1, 2}, nullOrNonFinite, false, data.FieldTypeFloat64},
		"NaN before 13.4":         {sorted, nan, nullOrNonFinite, false, data.FieldTypeNullableFloat64},
		"NaN from 13.4":           {sorted, nan, nullOnly, true, data.FieldTypeFloat64},
		"expressions before 13.4": {sorted, []float64{1, 2}, forExpressions, false, data.FieldTypeNullableFloat64},
	} {
		t.Run(name, func(t *testing.T) {
			timeColumn, a, b := data.NewField("time", nil, tc.times), data.NewField("a", nil, tc.values), data.NewField("b", nil, tc.values)
			frames, err := shapeSQLFrame(data.NewFrame("A", timeColumn, a, b), []any{tc.times, tc.values, tc.values}, tc.nulls)
			if err != nil || len(frames) != 2 {
				t.Fatalf("shapeSQLFrame() = %d frames, %v; want 2", len(frames), err)
			}
			for i, column := range []*data.Field{a, b} {
				value := frames[i].Fields[1]
				if value.Type() != tc.wantType || (value == column) != tc.kept {
					t.Errorf("series %d: type %s, kept %v; want %s, %v", i, value.Type(), value == column, tc.wantType, tc.kept)
				}
				if got := value.Labels["column"]; got != column.Name {
					t.Errorf("series %d: column label = %q, want %q", i, got, column.Name)
				}
			}
			// A sorted time column is kept, but only by the first frame.
			sorted := slices.IsSortedFunc(tc.times, time.Time.Compare)
			if kept := frames[0].Fields[0] == timeColumn; kept != sorted {
				t.Errorf("first frame kept the time column = %v, want %v", kept, sorted)
			}
			if frames[1].Fields[0] == timeColumn || !frames[1].Fields[0].At(0).(time.Time).Equal(t0) {
				t.Errorf("second frame must hold its own sorted time field")
			}
		})
	}
}

func TestGrafana134(t *testing.T) {
	for version, want := range map[string]bool{
		"13.4.0":                 true,
		"13.4.1":                 true,
		"13.10.0":                true,
		"14.0.0":                 true,
		"13.5.0-43210257101":     true,
		"13.4.0-43210257101":     false,
		"13.4.0-pre":             false,
		"13.4.0-beta1":           false,
		"13.4.0+security-01":     true,
		"13.4.1+security-02":     true,
		"13.3.1+security-01":     false,
		"13.4.0-123+security-01": false,
		"13.3.1":                 false,
		"12.4.15":                false,
		"0.0.0":                  false,
		"13.4":                   false,
		"":                       false,
	} {
		if got := grafana134(version); got != want {
			t.Errorf("grafana134(%q) = %v, want %v", version, got, want)
		}
	}
}

func TestNullabilityFor(t *testing.T) {
	for _, tc := range []struct {
		version         string
		fromExpressions bool
		want            nullability
	}{
		{"13.3.1", false, nullOrNonFinite},
		{"13.4.0", true, nullOnly},
		{"13.4.0", false, nullOnly},
	} {
		if got := nullabilityFor(tc.version, tc.fromExpressions); got != tc.want {
			t.Errorf("nullabilityFor(%q, %v) = %d, want %d", tc.version, tc.fromExpressions, got, tc.want)
		}
	}
}

func TestForExpressionsNullability(t *testing.T) {
	values := func(nullable bool) any {
		v, err := columnValues(arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Float64, Nullable: nullable},
			[]arrow.Array{arrowArray(t, arrow.PrimitiveTypes.Float64, `[1, 2]`)}, 2, forExpressions)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	if _, ok := values(true).([]*float64); !ok {
		t.Errorf("nullable column = %T, want []*float64", values(true))
	}
	if _, ok := values(false).([]float64); !ok {
		t.Errorf("non-nullable column = %T, want []float64", values(false))
	}

	at := time.Unix(1700000000, 0).UTC()
	frames, err := shapeSQLFrame(data.NewFrame("A",
		data.NewField("time", nil, []time.Time{at, at}),
		data.NewField("value", nil, []float64{1, 2}),
	), nil, forExpressions)
	if err != nil || len(frames) != 1 {
		t.Fatalf("shapeSQLFrame() = %d frames, %v; want 1", len(frames), err)
	}
	if got := frames[0].Fields[1].Type(); got != data.FieldTypeNullableFloat64 {
		t.Errorf("series type = %s, want %s", got, data.FieldTypeNullableFloat64)
	}
}

func TestNullOnlyLeavesOnlyNullsNullable(t *testing.T) {
	inf := math.Inf(1)
	column, err := columnValues(arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Float64},
		[]arrow.Array{arrowArray(t, arrow.PrimitiveTypes.Float64, `["NaN", "-Inf", 1]`)}, 3, nullOnly)
	if _, ok := column.([]float64); err != nil || !ok {
		t.Errorf("columnValues() = %T, %v; want []float64", column, err)
	}

	at := time.Unix(1700000000, 0).UTC()
	frames, err := shapeSQLFrame(data.NewFrame("A",
		data.NewField("time", nil, []time.Time{at, at, at, at}),
		data.NewField("channel", nil, []string{"a", "a", "b", "b"}),
		data.NewField("value", nil, []*float64{new(1.0), nil, new(inf), new(4.0)}),
	), nil, nullOnly)
	if err != nil || len(frames) != 2 {
		t.Fatalf("shapeSQLFrame() = %d frames, %v; want 2", len(frames), err)
	}
	for _, f := range frames {
		value := f.Fields[1]
		want := map[string]data.FieldType{"a": data.FieldTypeNullableFloat64, "b": data.FieldTypeFloat64}[value.Labels["channel"]]
		if value.Type() != want {
			t.Errorf("series %s type = %s, want %s", value.Labels["channel"], value.Type(), want)
		}
	}

	s := AggregationSeries{Values: []float64{math.NaN(), inf}}
	if got, ok := s.fieldValues(nullOnly).([]float64); !ok || len(got) != 2 {
		t.Errorf("fieldValues(nullOnly) = %T, want []float64", s.fieldValues(nullOnly))
	}
}

// A stream shaped from its decoded columns must match shaping the table frame alone.
func TestShapeFromColumnsMatchesFrame(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}},
		{Name: "channel", Type: arrow.BinaryTypes.String},
		{Name: "ok", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "value", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "count", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	row := 0
	stream := sqlArrowStream(t, schema, 3, func(rb *array.RecordBuilder) {
		for range 8 {
			rb.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(1700000000000000000 + int64(row*7%24)))
			rb.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("channel_%d", row%3))
			rb.Field(2).(*array.BooleanBuilder).Append(row%2 == 0)
			switch value := rb.Field(3).(*array.Float64Builder); row % 5 {
			case 0:
				value.AppendNull()
			case 1:
				value.Append(math.NaN())
			default:
				value.Append(float64(row))
			}
			rb.Field(4).(*array.Int32Builder).Append(int32(row))
			row++
		}
	})
	for _, nulls := range []nullability{nullOrNonFinite, nullOnly, forExpressions} {
		decode := func(format sqlutil.FormatQueryOption) data.Frames {
			frames, err := frameFromArrowStream(io.NopCloser(bytes.NewReader(stream)), "A", testRowLimit, format, nulls)
			if err != nil {
				t.Fatalf("frameFromArrowStream() error = %v", err)
			}
			return frames
		}
		want, err := shapeSQLFrame(decode(sqlutil.FormatOptionTable)[0], nil, nulls)
		if err != nil {
			t.Fatalf("shapeSQLFrame() error = %v", err)
		}
		wantJSON, _ := json.Marshal(want)
		if gotJSON, err := json.Marshal(decode(sqlutil.FormatOptionTimeSeries)); err != nil || string(gotJSON) != string(wantJSON) {
			t.Errorf("nullability %d: frames = %s, %v; want %s", nulls, gotJSON, err, wantJSON)
		}
	}
}
