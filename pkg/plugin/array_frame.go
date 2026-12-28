package plugin

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/grafana/grafana-plugin-sdk-go/data"
)

// maxArrayElements is the longest array a whole-array query reads, one field per element. A query
// whose latest array is longer fails before it runs; an older, longer array in the range is cut.
const maxArrayElements = 256

// arrayColumns holds the last array of each bucket, split into one column per element. A column
// has a missing value in each row whose array is too short to reach it.
type arrayColumns struct {
	times   []time.Time
	numbers []AggregationSeries // an array of numbers; only Values and missing are used
	strings [][]*string         // an array of strings
	length  int                 // the longest array seen, columns past maxArrayElements included
}

// decodeArrayColumns reads a bucketed array table, drawing each bucket at the time of its last array.
func decodeArrayColumns(binary []byte, isEnum bool) (arrayColumns, error) {
	var out arrayColumns
	var tsIdx, valueIdx int
	open := func(schema *arrow.Schema) error {
		ts, values := schema.FieldIndices("last_timestamp"), schema.FieldIndices("last_value")
		if len(ts) == 0 || len(values) == 0 {
			return fmt.Errorf("array Arrow schema missing last_timestamp or last_value: have %v", schema.Fields())
		}
		tsIdx, valueIdx = ts[0], values[0]
		return nil
	}
	each := func(rec arrow.RecordBatch) error {
		ts, tsOK := rec.Column(tsIdx).(*array.Int64)
		lists, listsOK := rec.Column(valueIdx).(*array.List)
		if !tsOK || !listsOK {
			return fmt.Errorf("unexpected Arrow array column types %T, %T", rec.Column(tsIdx), rec.Column(valueIdx))
		}
		numbers, numbersOK := lists.ListValues().(*array.Float64)
		texts, textsOK := lists.ListValues().(*array.String)
		if (isEnum && !textsOK) || (!isEnum && !numbersOK) {
			return fmt.Errorf("unexpected Arrow array element type %T", lists.ListValues())
		}
		for row := 0; row < ts.Len(); row++ {
			start, end := lists.ValueOffsets(row)
			n := int(end - start)
			if lists.IsNull(row) {
				n = 0
			}
			out.length = max(out.length, n)
			rows := len(out.times)
			out.times = append(out.times, time.Unix(0, ts.Value(row)))
			width := min(n, maxArrayElements)
			if isEnum {
				for len(out.strings) < width {
					out.strings = append(out.strings, make([]*string, rows))
				}
				for i := range out.strings {
					var v *string
					if j := int(start) + i; i < n && texts.IsValid(j) {
						v = new(strings.Clone(texts.Value(j)))
					}
					out.strings[i] = append(out.strings[i], v)
				}
				continue
			}
			for len(out.numbers) < width {
				var column AggregationSeries
				for range rows {
					column.appendValue(0, true)
				}
				out.numbers = append(out.numbers, column)
			}
			for i := range out.numbers {
				j := int(start) + i
				if i < n && numbers.IsValid(j) {
					out.numbers[i].appendValue(numbers.Value(j), false)
				} else {
					out.numbers[i].appendValue(0, true)
				}
			}
		}
		return nil
	}
	err := readArrowBatches(binary, open, each)
	return out, err
}

// arrayFrames returns one wide frame with a field per element, named <channel>[i] and labelled with
// its index, so alerting and the Heatmap panel tell the fields apart. A result with no elements gets
// no frame.
func arrayFrames(a arrayColumns, isEnum bool, qm NominalQueryModel, nulls nullability) data.Frames {
	width := len(a.numbers)
	if isEnum {
		width = len(a.strings)
	}
	if width == 0 {
		return nil
	}
	frame := data.NewFrame(qm.Channel, data.NewField("time", nil, a.times))
	// Like a string channel, strings go in a table frame so panels such as Stat can read them.
	frame.Meta = &data.FrameMeta{Type: data.FrameTypeTable, PreferredVisualization: data.VisTypeTable}
	if !isEnum {
		frame.Meta = &data.FrameMeta{Type: data.FrameTypeTimeSeriesWide, TypeVersion: data.FrameTypeVersion{0, 1}}
	}
	for i := range width {
		name := fmt.Sprintf("%s[%d]", qm.Channel, i)
		labels := data.Labels{"index": strconv.Itoa(i)}
		var field *data.Field
		if isEnum {
			field = data.NewField(name, labels, a.strings[i])
			field.Config = &data.FieldConfig{DisplayNameFromDS: name}
		} else {
			field = data.NewField(name, labels, a.numbers[i].fieldValues(nulls))
			field.Config = fieldConfigForNumeric(&qm, name, true)
		}
		frame.Fields = append(frame.Fields, field)
	}
	if a.length > maxArrayElements {
		frame.AppendNotices(data.Notice{
			Severity: data.NoticeSeverityWarning,
			Text: fmt.Sprintf("Showing the first %d of %d elements of channel `%s`. To read a later element, add a query that reads its index.",
				maxArrayElements, a.length, qm.Channel),
		})
	}
	return data.Frames{frame}
}
