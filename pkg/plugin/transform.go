package plugin

import (
	"cmp"
	"fmt"
	"maps"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	unitsapi "github.com/nominal-io/nominal-api-go/scout/units/api"
)

// transformBatchResult converts a single batch result to a Grafana DataResponse.
func (e *NominalQueryExecution) transformBatchResult(result computeapi.ComputeWithUnitsResult, qm NominalQueryModel) (response backend.DataResponse) {
	// Batch execution runs in its own goroutines, outside the SDK gRPC panic
	// recovery. A malformed result must fail only its own query.
	defer func() {
		if r := recover(); r != nil {
			log.DefaultLogger.Error("Recovered panic while transforming query result",
				"channel", qm.Channel,
				"panic", fmt.Sprintf("%v", r),
				"stack", string(debug.Stack()),
			)
			response = backend.ErrDataResponse(
				backend.StatusInternal,
				"Internal error while processing query result",
			)
		}
	}()

	qm.ChannelUnit = computedUnit(result.UnitResult)
	err := result.ComputeResult.AcceptFuncs(
		func(computeResponse computeapi.ComputeNodeResponse) error {
			result, transformErr := e.transformNominalResponseFromClient(computeResponse, qm)
			if transformErr != nil {
				response = backend.ErrDataResponse(
					backend.StatusInternal,
					fmt.Sprintf("Transform failed: %v", transformErr),
				)
				return nil
			}

			if result.IsLog {
				frame := logLinesFrame(qm.Channel, &result.LogLines)
				if notice := emptyLogNotice(qm, result.LogLines.Len()); notice != "" {
					frame.AppendNotices(data.Notice{Severity: data.NoticeSeverityWarning, Text: notice})
				}
				log.DefaultLogger.Debug("Successfully processed log query",
					"entries", result.LogLines.Len())
				response.Frames = append(response.Frames, frame)
			} else {
				if result.Array != nil {
					response.Frames = arrayFrames(*result.Array, result.IsEnum, qm, e.nulls)
				} else {
					response.Frames = framesFor(result, qm, e.splitGroupLimit(qm), e.nulls)
				}
				log.DefaultLogger.Debug("Successfully processed query", "frames", len(response.Frames))
				// The fieldless frame carries the warning, since Grafana shows notices only from frames.
				if _, ok := noMatchNotice(qm); ok && len(response.Frames) == 0 {
					response = noMatchResponse(qm)
				} else if qm.ChannelDataType == ChannelDataTypeStruct && len(response.Frames) == 0 {
					// Points where the field is missing or of another type are left out, so a wrong
					// path reads as no data.
					response = warningResponse(qm, fmt.Sprintf(
						"No %s values at `%s` in channel `%s` in this time range. If the channel has data here, check the field path and its type.",
						qm.valueType(), qm.StructFieldPath, qm.Channel))
				} else if qm.isArray() && !qm.wholeArray() && len(response.Frames) == 0 {
					// Points whose array has no element at the index are left out.
					index, _ := qm.arrayIndex()
					response = warningResponse(qm, fmt.Sprintf(
						"No values at index %d in channel `%s` in this time range. If the channel has data here, check the index.",
						index, qm.Channel))
				}
			}

			return nil
		},
		func(errorResult computeapi.ErrorResult) error {
			errType := string(errorResult.ErrorType)
			status := int(errorResult.Code)
			fail := func(msg string) {
				response = backend.ErrDataResponseWithSource(backend.Status(status), backend.ErrorSourceDownstream, msg)
			}
			if strings.Contains(errType, "AssetNotFound") {
				msg := fmt.Sprintf("Asset `%s` not found.", qm.AssetRid)
				if raw := qm.TemplateSources.AssetRid; raw != "" {
					msg = fmt.Sprintf("Asset is `%s`, currently `%s`. No asset has that RID. Check that variable.", raw, qm.AssetRid)
				}
				fail(msg)
				return nil
			}
			if hint := throttleMessage(status, errType, !e.config.UsesOAuth()); hint != "" {
				fail(fmt.Sprintf("%s [channel=%s, reason=%s]", hint, qm.Channel, errType))
				return nil
			}
			// The type the query sends no longer matches the channel, usually because the channel's
			// type changed after the query was saved.
			if strings.Contains(errType, "ChannelHasWrongType") {
				fail(fmt.Sprintf("Channel `%s` is not a %s channel. %s If it is one of those, re-select the channel to update its type. (%s)",
					qm.Channel, cmp.Or(qm.ChannelDataType, ChannelDataTypeNumeric), supportedChannelTypesText, errType))
				return nil
			}

			errMsg := fmt.Sprintf("Compute error: %v (code: %v) [channel=%s, dataType=%s]", errorResult.ErrorType, errorResult.Code, qm.Channel, qm.ChannelDataType)
			// A channel kept across an asset or dataset change may not exist in the new source.
			// A dataset that does not exist, or that the user cannot read, returns this same error.
			if strings.Contains(errType, "UnableToResolve") {
				errMsg = fmt.Sprintf("Channel %q not found in data scope %q (%s)", qm.Channel, qm.DataScopeName, errType)
				if qm.DatasetRid != "" {
					errMsg = fmt.Sprintf("Channel %q or dataset %s not found (%s)", qm.Channel, qm.DatasetRid, errType)
				}
			}
			if strings.Contains(errType, "SelectSeriesResolvedNoChannels") {
				// The same error comes back when the filters match no series, when the data scope is
				// wrong, and when a filter contradicts the scope's own tags. Grafana shows notices only
				// from frame metadata, so this returns a frame rather than an error.
				if len(qm.datasetTagFilters()) > 0 {
					response = noMatchResponse(qm)
					return nil
				}
				// The range is clipped to the run, so the channel has no points in the overlap.
				if qm.Run != nil {
					response = warningResponse(qm, fmt.Sprintf(
						"Channel %q has no data in data scope %q of run %s for this time range.", qm.Channel, qm.DataScopeName, qm.Run.label()))
					return nil
				}
				// Usually an asset without the data scope, for example after a $scope variable
				// outlives a change of asset. A data source the user cannot read gives the same error.
				if qm.DatasetRid == "" {
					errMsg = fmt.Sprintf("Found no data in data scope %q (%s). Check that the asset has this data scope.", qm.DataScopeName, errType)
				}
			}

			fail(errMsg)
			return nil
		},
		func(typeName string) error {
			response = backend.ErrDataResponse(
				backend.StatusInternal,
				fmt.Sprintf("Unknown result type: %s", typeName),
			)
			return nil
		},
	)

	if err != nil {
		return backend.ErrDataResponse(
			backend.StatusInternal,
			fmt.Sprintf("Failed to process result: %v", err),
		)
	}
	setRunWindow(response.Frames, qm, false)
	return response
}

// aggregationLabel tells apart the series of a split result that has several aggregations.
const aggregationLabel = "nominal.aggregation"

// maxSplitSeries is the most series a split query returns to a dashboard.
const maxSplitSeries = 500

// framesPerGroup is the number of frames each group of a split query produces.
func framesPerGroup(qm NominalQueryModel) int {
	if qm.valueType() == ChannelDataTypeString {
		return 1
	}
	return max(1, len(qm.Aggregations))
}

// splitGroupLimit is the most groups a query returns. Alert queries have no limit, because each
// series is an alert instance.
func (e *NominalQueryExecution) splitGroupLimit(qm NominalQueryModel) int {
	if e.fromAlert {
		return 0
	}
	return max(1, maxSplitSeries/framesPerGroup(qm))
}

// framesFor builds the frames of a decoded numeric or enum result, one set per group in label order.
// A positive limit keeps only that many groups and adds a warning to the first frame.
func framesFor(result TransformResult, qm NominalQueryModel, limit int, nulls nullability) data.Frames {
	slices.SortStableFunc(result.Groups, func(a, b seriesGroup) int {
		return naturalCompare(a.Labels.String(), b.Labels.String())
	})
	total := max(result.GroupCount, len(result.Groups))
	if limit > 0 && total > limit {
		result.Groups = result.Groups[:limit]
	}
	var frames data.Frames
	for _, g := range result.Groups {
		frames = append(frames, groupFrames(g, result.IsEnum, qm, nulls)...)
	}
	if len(frames) > 0 && limit > 0 && total > limit {
		shown := fmt.Sprintf("the first %d", limit)
		if per := framesPerGroup(qm); per > 1 {
			shown = fmt.Sprintf("the first %d, %d series across %d aggregations", limit, limit*per, per)
		}
		frames[0].AppendNotices(data.Notice{
			Severity: data.NoticeSeverityWarning,
			Text: fmt.Sprintf("Split by %s returned %d tag combinations. Showing %s. Add a filter to narrow the split.",
				strings.Join(qm.SplitByTags, ", "), total, shown),
		})
	}
	return frames
}

func groupFrames(g seriesGroup, isEnum bool, qm NominalQueryModel, nulls nullability) data.Frames {
	labels := g.Labels
	name := qm.seriesName()
	suffix := labelPairs(labels)
	named := func(name string) string {
		if suffix == "" {
			return name
		}
		return name + " " + suffix
	}

	// Empty series get no frame. State timeline and status history panels show "No data" only
	// for a query with no frames; any frame without rows makes them report a missing time field.
	// Alerting reads no frames as NoData.
	if isEnum {
		if len(g.StringValues) == 0 {
			return nil
		}
		capTimes(g.TimePoints, qm.Range.To)
		frame := data.NewFrame(named(name))
		// Mark enum frames as table type so panels like Stat can pick up string fields.
		// Time series frames filter to numeric fields only by default.
		frame.Meta = &data.FrameMeta{
			Type:                   data.FrameTypeTable,
			PreferredVisualization: data.VisTypeTable,
		}
		valueField := data.NewField("value", labels, g.StringValues)
		valueField.Config = &data.FieldConfig{DisplayNameFromDS: frame.Name}
		frame.Fields = append(frame.Fields, data.NewField("time", nil, g.TimePoints), valueField)
		return data.Frames{frame}
	}

	var frames data.Frames
	bucketed := !slices.Contains(qm.Aggregations, AggLTTB)
	for _, agg := range g.AggSeries {
		if bucketed {
			agg.dropMissingBuckets()
			if agg.ownTimes {
				agg.dropOutsideRange(qm.Range)
			}
		}
		if len(agg.Values) == 0 {
			continue
		}
		capTimes(agg.TimePoints, qm.Range.To)
		displayName := name
		fieldLabels := labels
		if qm.ExplicitAggregations {
			displayName = fmt.Sprintf("%s (%s)", name, agg.Name)
			if labels != nil && len(qm.Aggregations) > 1 {
				// The group's labels go in last, so a split tag of the same name keeps its value.
				fieldLabels = data.Labels{aggregationLabel: agg.Name}
				maps.Copy(fieldLabels, labels)
			}
		}
		displayName = named(displayName)
		frame := data.NewFrame(displayName)
		if labels != nil {
			frame.Meta = &data.FrameMeta{Type: data.FrameTypeTimeSeriesMulti, TypeVersion: data.FrameTypeVersion{0, 1}}
		}
		valueField := data.NewField("value", fieldLabels, agg.fieldValues(nulls))
		valueField.Config = fieldConfigForNumeric(&qm, displayName, agg.CarriesChannelUnit)
		frame.Fields = append(frame.Fields, data.NewField("time", nil, agg.TimePoints), valueField)
		frames = append(frames, frame)
	}
	return frames
}

// labelPairs joins key=value pairs ordered by key, as a series name suffix.
func labelPairs(labels data.Labels) string {
	keys := slices.Sorted(maps.Keys(labels))
	pairs := make([]string, len(keys))
	for i, k := range keys {
		pairs[i] = k + "=" + labels[k]
	}
	return strings.Join(pairs, " ")
}

// tagFilterRows formats the filter rows of a query for a notice.
func tagFilterRows(qm NominalQueryModel) string {
	rows := make([]string, len(qm.filterRows()))
	for i, f := range qm.filterRows() {
		rows[i] = formatTagFilter(f)
	}
	return strings.Join(rows, "; ")
}

func formatTagFilter(f TagFilter) string {
	return fmt.Sprintf("%s %s %s", f.Key, f.Operator, cmp.Or(strings.Join(f.Values, ", "), "(no values)"))
}

// emptyLogNotice explains an empty first page of a filtered log query. A continuing page with no
// lines only means the end of the data, so it gets none.
func emptyLogNotice(qm NominalQueryModel, lines int) string {
	if lines > 0 || qm.ScrollPage || (len(qm.filterRows()) == 0 && qm.LogSearch == "") {
		return ""
	}
	text := "No log lines match"
	if len(qm.filterRows()) > 0 {
		text += " the filters " + tagFilterRows(qm)
		if qm.LogSearch != "" {
			text += " and"
		}
	}
	if qm.LogSearch != "" {
		text += " the search " + qm.LogSearch
	}
	return text + ". Check the filters, the search and the time range."
}

// noMatchNotice warns that a query's tag filters or split keys left it without data. It reports
// false for a query with neither, since nothing it sets can explain the missing data.
func noMatchNotice(qm NominalQueryModel) (data.Notice, bool) {
	var with, check []string
	if len(qm.datasetTagFilters()) > 0 {
		with = append(with, "the tag filters "+tagFilterRows(qm))
		check = append(check, "the filters")
	}
	if len(qm.SplitByTags) > 0 {
		with = append(with, "split by "+strings.Join(qm.SplitByTags, ", "))
		check = append(check, "the split keys")
	}
	if len(with) == 0 {
		return data.Notice{}, false
	}
	text := fmt.Sprintf("No data for channel %q", qm.Channel)
	if qm.ChannelDataType == ChannelDataTypeStruct {
		text += fmt.Sprintf(" at `%s`", qm.StructFieldPath)
		check = append(check, "the field path")
	}
	if qm.isArray() && !qm.wholeArray() {
		index, _ := qm.arrayIndex()
		text += fmt.Sprintf(" at index %d", index)
		check = append(check, "the index")
	}
	if qm.DatasetRid == "" {
		text += fmt.Sprintf(" in data scope %q", qm.DataScopeName)
		check = append(check, "the data scope")
	}
	text += fmt.Sprintf(" with %s. Check %s and the time range.", strings.Join(with, " and "), strings.Join(check, ", "))
	return data.Notice{Severity: data.NoticeSeverityWarning, Text: text}, true
}

func noMatchResponse(qm NominalQueryModel) backend.DataResponse {
	notice, _ := noMatchNotice(qm)
	return warningResponse(qm, notice.Text)
}

// warningResponse is a fieldless frame, which Grafana reads as no data, carrying a warning.
func warningResponse(qm NominalQueryModel, text string) backend.DataResponse {
	frame := data.NewFrame(qm.Channel)
	frame.AppendNotices(data.Notice{Severity: data.NoticeSeverityWarning, Text: text})
	return backend.DataResponse{Frames: data.Frames{frame}}
}

// setRunWindow puts the window of a run query's run in the metadata of its numeric and enum frames,
// where the frontend reads it to shade the time outside the run. missed marks a query whose range
// lies outside the run. Log frames carry their own metadata.
func setRunWindow(frames data.Frames, qm NominalQueryModel, missed bool) {
	if qm.Run == nil || qm.ChannelDataType == ChannelDataTypeLog {
		return
	}
	window := map[string]any{"rid": qm.Run.Rid, "title": qm.Run.Title, "startMs": qm.Run.StartMs}
	if qm.Run.EndMs != nil {
		window["endMs"] = *qm.Run.EndMs
	}
	if missed {
		window["missed"] = true
	}
	for _, frame := range frames {
		if frame.Meta == nil {
			frame.Meta = &data.FrameMeta{}
		}
		frame.Meta.Custom = map[string]any{"runWindow": window}
	}
}

// runMissResponse answers a query whose range lies outside its run without asking the server. A
// log query gets an empty log frame so the Logs panel still renders; its notice is left off a
// scroll page, where an empty page only means the end of the data.
func runMissResponse(qm NominalQueryModel) backend.DataResponse {
	text := fmt.Sprintf("Run %s does not overlap this time range.", qm.Run.label())
	if qm.ChannelDataType != ChannelDataTypeLog {
		response := warningResponse(qm, text)
		setRunWindow(response.Frames, qm, true)
		return response
	}
	frame := logLinesFrame(qm.Channel, &logLines{})
	if !qm.ScrollPage {
		frame.AppendNotices(data.Notice{Severity: data.NoticeSeverityWarning, Text: text})
	}
	return backend.DataResponse{Frames: data.Frames{frame}}
}

type TransformResult struct {
	// Groups holds the series, one entry per tag group. An ungrouped result is one group with
	// nil Labels. IsEnum says whether the groups hold enum points rather than numeric series.
	Groups []seriesGroup
	IsEnum bool
	// GroupCount is the number of groups in the response. It exceeds len(Groups) when the groups
	// past the split limit were left out.
	GroupCount int

	// Array is set for a whole-array query, which reads every element. IsEnum says whether they are strings.
	Array *arrayColumns

	// Log path
	IsLog    bool
	LogLines logLines
}

type seriesGroup struct {
	Labels data.Labels

	// Numeric series from an Arrow response, one entry per requested aggregation
	AggSeries []AggregationSeries

	// Enum path
	TimePoints   []time.Time
	StringValues []string
}

func unsupportedComputeResponse[T any](typeName string) func(T) error {
	return func(T) error {
		return unsupportedComputeResponseError(typeName)
	}
}

func unsupportedComputeResponseError(typeName string) error {
	return fmt.Errorf("compute response type %q is not supported by the plugin", typeName)
}

// Variable so a test can inject a panic into the result transform.
var decodeArrowBucketedNumeric = func(plot computeapi.ArrowPlot, specs []aggColumnSpec, limit int) ([]seriesGroup, int, error) {
	return decodeArrowGroups(plot.ArrowBinary, func() batchDecoder { return newNumericDecoder(specs) }, limit)
}

// transformNominalResponseFromClient converts a compute response into a
// TransformResult. qm names the aggregation columns the Arrow numeric arms read.
func (e *NominalQueryExecution) transformNominalResponseFromClient(response computeapi.ComputeNodeResponse, qm NominalQueryModel) (TransformResult, error) {
	log.DefaultLogger.Debug("Transforming conjure client response")

	var result TransformResult

	// Raw (LTTB) and bucketed Arrow responses differ only in which columns the specs name.
	arrowNumeric := func(plot computeapi.ArrowPlot) error {
		var specs []aggColumnSpec
		for _, agg := range qm.Aggregations {
			specs = append(specs, aggColumnSpecFromEnum(agg))
		}
		if len(specs) == 0 {
			return fmt.Errorf("no aggregation fields requested for Arrow numeric response")
		}
		var err error
		result.Groups, result.GroupCount, err = decodeArrowBucketedNumeric(plot, specs, e.splitGroupLimit(qm))
		return err
	}

	grouped := func(g computeapi.GroupedComputeNodeResponses) error {
		labels := make([]data.Labels, len(g.Responses))
		keys := make([]string, len(g.Responses))
		order := make([]int, len(g.Responses))
		for i, r := range g.Responses {
			labels[i] = data.Labels{}
			if err := r.Grouping.AcceptFuncs(
				func(tags map[string]string) error { maps.Copy(labels[i], tags); return nil },
				func(typeName string) error { return fmt.Errorf("unsupported grouping %q", typeName) },
			); err != nil {
				return err
			}
			// Empty tags mean the series is not split, as in parseGroupTags.
			if len(labels[i]) == 0 {
				labels[i] = nil
			}
			keys[i], order[i] = labels[i].String(), i
		}
		// Past the split limit, only the first groups in label order are transformed.
		if limit := e.splitGroupLimit(qm); limit > 0 && len(order) > limit {
			slices.SortStableFunc(order, func(a, b int) int { return naturalCompare(keys[a], keys[b]) })
			order = order[:limit]
		}
		for _, i := range order {
			inner, err := e.transformNominalResponseFromClient(g.Responses[i].Response, qm)
			if err != nil {
				return err
			}
			result.IsEnum = inner.IsEnum
			for _, ig := range inner.Groups {
				ig.Labels = labels[i]
				result.Groups = append(result.Groups, ig)
			}
		}
		result.GroupCount = len(result.Groups) + len(g.Responses) - len(order)
		return nil
	}

	// AcceptFuncs invokes a selected nil handler, so every arm needs one.
	visitErr := response.AcceptFuncs(
		unsupportedComputeResponse[[]computeapi.Range]("range"),
		unsupportedComputeResponse[computeapi.RangesSummary]("rangesSummary"),
		unsupportedComputeResponse[*computeapi.Range]("rangeValue"),
		unsupportedComputeResponse[computeapi.NumericPlot]("numeric"),
		unsupportedComputeResponse[computeapi.BucketedNumericPlot]("bucketedNumeric"),
		unsupportedComputeResponse[*computeapi.NumericPoint]("numericPoint"),
		unsupportedComputeResponse[*computeapi.SinglePoint]("singlePoint"),
		arrowNumeric,
		arrowNumeric,
		unsupportedComputeResponse[computeapi.EnumPlot]("enum"),
		// enumPointFunc - single-point enum response (value is already a resolved string)
		func(ep *computeapi.EnumPoint) error {
			result.IsEnum = true
			if ep == nil {
				result.Groups = []seriesGroup{{}}
				return nil
			}
			seconds := int64(ep.Timestamp.Seconds)
			nanos := int64(ep.Timestamp.Nanos)
			result.Groups = []seriesGroup{{
				TimePoints:   []time.Time{time.Unix(seconds, nanos)},
				StringValues: []string{ep.Value},
			}}
			return nil
		},
		unsupportedComputeResponse[computeapi.BucketedEnumPlot]("bucketedEnum"),
		unsupportedComputeResponse[computeapi.ArrowPlot]("arrowEnum"),
		func(plot computeapi.ArrowPlot) error {
			var err error
			result.Groups, result.GroupCount, err = decodeArrowGroups(plot.ArrowBinary, func() batchDecoder { return newEnumDecoder(qm.Range) }, e.splitGroupLimit(qm))
			result.IsEnum = true
			return err
		},
		func(paged computeapi.PagedLogPlot) error {
			n := min(len(paged.Timestamps), len(paged.Values))
			if len(paged.Timestamps) != len(paged.Values) {
				log.DefaultLogger.Warn("Paged log response has mismatched timestamp and value counts; truncating",
					"timestamps", len(paged.Timestamps), "values", len(paged.Values))
			}
			result.LogLines = newLogLines(n)
			labelEncoder := newLogLabelEncoder(qm.Channel)
			// Newest first, so lines at one time keep the service's order and the last line is the
			// cursor for the page before.
			for i := n - 1; i >= 0; i-- {
				ts := paged.Timestamps[i]
				val := paged.Values[i]

				t := time.Unix(int64(ts.Seconds), int64(ts.Nanos))
				labels := labelEncoder.encode(val.Args)
				result.LogLines.add(t, val.Message, labels, &val.Id)
			}
			result.IsLog = true
			log.DefaultLogger.Debug("Extracted paged log data",
				"entries", result.LogLines.Len())
			return nil
		},
		func(lp *computeapi.LogPoint) error {
			if lp == nil {
				result.IsLog = true
				return nil
			}
			result.LogLines = newLogLines(1)
			t := time.Unix(int64(lp.Timestamp.Seconds), int64(lp.Timestamp.Nanos))
			labels := marshalLogArgs(lp.Value.Args, qm.Channel)
			result.LogLines.add(t, lp.Value.Message, labels, &lp.Value.Id)
			result.IsLog = true
			return nil
		},
		unsupportedComputeResponse[computeapi.ArrowPlot]("arrowLog"),
		unsupportedComputeResponse[computeapi.CartesianPlot]("cartesian"),
		unsupportedComputeResponse[computeapi.BucketedCartesianPlot]("bucketedCartesian"),
		unsupportedComputeResponse[computeapi.BucketedCartesian3dPlot]("bucketedCartesian3d"),
		unsupportedComputeResponse[computeapi.FrequencyDomainPlot]("frequencyDomain"),
		unsupportedComputeResponse[computeapi.FrequencyDomainPlotV2]("frequencyDomainV2"),
		unsupportedComputeResponse[computeapi.SpectrogramPlot]("spectrogram"),
		unsupportedComputeResponse[computeapi.BucketedFrequencyDomainPlot]("bucketedFrequencyDomain"),
		unsupportedComputeResponse[computeapi.NumericHistogramPlot]("numericHistogram"),
		unsupportedComputeResponse[computeapi.EnumHistogramPlot]("enumHistogram"),
		unsupportedComputeResponse[computeapi.CurveFitResult]("curveFit"),
		unsupportedComputeResponse[computeapi.CurveFitResultV2]("curveFitV2"),
		grouped,
		func(plot computeapi.ArrowArrayPlot) error {
			decode := func(binary []byte, isEnum bool) error {
				columns, err := decodeArrayColumns(binary, isEnum)
				result.Array, result.IsEnum = &columns, isEnum
				return err
			}
			return plot.AcceptFuncs(
				func(p computeapi.BucketedNumericArrayPlot) error { return decode(p.ArrowBinary, false) },
				func(p computeapi.BucketedEnumArrayPlot) error { return decode(p.ArrowBinary, true) },
				unsupportedComputeResponseError,
			)
		},
		unsupportedComputeResponse[computeapi.ArrowPlot]("bucketedStruct"),
		unsupportedComputeResponse[computeapi.ArrowPlot]("arrowStruct"),
		unsupportedComputeResponse[computeapi.ArrowPlot]("fullResolution"),
		unsupportedComputeResponse[computeapi.ArrowPlot]("arrowBucketedMultivariate"),
		unsupportedComputeResponse[computeapi.BucketedMultivariatePlot]("multivariate"),
		unsupportedComputeResponseError,
	)

	if visitErr != nil {
		return TransformResult{}, fmt.Errorf("failed to process response: %w", visitErr)
	}

	return result, nil
}

// newEnumDecoder takes each bucket's most frequent category as its value. Count
// ties go to the bucket's last value when it is among them, and otherwise to the
// category seen first in the response. A bucket is drawn at its end, except that a
// bucket holding a single sample inside timeRange is drawn at that sample's time.
func newEnumDecoder(timeRange backend.TimeRange) batchDecoder {
	var tsIdx, histIdx, lastIdx, firstTsIdx []int
	open := func(schema *arrow.Schema) error {
		tsIdx, histIdx, lastIdx, firstTsIdx = schema.FieldIndices("end_bucket_timestamp"), schema.FieldIndices("histogram"), schema.FieldIndices("last_value"), schema.FieldIndices("first_timestamp")
		if len(tsIdx) == 0 || len(histIdx) == 0 || len(lastIdx) == 0 || len(firstTsIdx) == 0 {
			return fmt.Errorf("enum Arrow schema missing end_bucket_timestamp, histogram, last_value or first_timestamp: have %v", schema.Fields())
		}
		return nil
	}

	times, values := []time.Time{}, []string{}
	// Category names are cloned once so values do not alias Arrow buffers.
	rank := map[string]int{}
	var names []string
	each := func(rec arrow.RecordBatch) error {
		ts, tsOK := rec.Column(tsIdx[0]).(*array.Int64)
		hist, histOK := rec.Column(histIdx[0]).(*array.Map)
		last, lastOK := rec.Column(lastIdx[0]).(*array.String)
		firstTs, firstTsOK := rec.Column(firstTsIdx[0]).(*array.Int64)
		if !tsOK || !histOK || !lastOK || !firstTsOK {
			return fmt.Errorf("unexpected Arrow enum column types %T, %T, %T, %T", rec.Column(tsIdx[0]), rec.Column(histIdx[0]), rec.Column(lastIdx[0]), rec.Column(firstTsIdx[0]))
		}
		keys, keysOK := hist.Keys().(*array.String)
		counts, countsOK := hist.Items().(*array.Uint64)
		if !keysOK || !countsOK {
			return fmt.Errorf("unexpected Arrow histogram types %T, %T", hist.Keys(), hist.Items())
		}
		for i := 0; i < ts.Len(); i++ {
			start, end := hist.ValueOffsets(i)
			mode, best := -1, uint64(0)
			lastRank, lastCount := -1, uint64(0)
			total := uint64(0)
			for j := int(start); j < int(end); j++ {
				key := keys.Value(j)
				r, ok := rank[key]
				if !ok {
					r = len(names)
					name := strings.Clone(key)
					rank[name] = r
					names = append(names, name)
				}
				c := counts.Value(j)
				total += c
				if key == last.Value(i) {
					lastRank, lastCount = r, c
				}
				if mode < 0 || c > best || (c == best && r < mode) {
					mode, best = r, c
				}
			}
			if lastRank >= 0 && lastCount == best {
				mode = lastRank
			}
			if mode < 0 {
				return fmt.Errorf("enum Arrow bucket at %d has an empty histogram", ts.Value(i))
			}
			at := time.Unix(0, ts.Value(i))
			if sample := time.Unix(0, firstTs.Value(i)); total == 1 && !sample.Before(timeRange.From) && !sample.After(timeRange.To) {
				at = sample
			}
			times = append(times, at)
			values = append(values, names[mode])
		}
		return nil
	}
	finish := func() seriesGroup {
		return seriesGroup{TimePoints: times, StringValues: values}
	}
	return batchDecoder{open, each, finish}
}

// computedUnit returns the unit symbol compute reports for a single series, or "" when it has none.
func computedUnit(result computeapi.ComputeUnitResult) string {
	var symbol string
	none := func(string) error { return nil }
	_ = result.AcceptFuncs(func(single computeapi.UnitResult) error {
		return single.AcceptFuncs(func(s unitsapi.UnitSymbol) error {
			symbol = strings.TrimSpace(string(s))
			return nil
		}, func([]computeapi.UnitComputationError) error { return nil }, none)
	},
		func(computeapi.CartesianUnitResult) error { return nil },
		func(computeapi.Cartesian3dUnitResult) error { return nil },
		func(computeapi.MultivariateUnitResult) error { return nil },
		none)
	return symbol
}

// carriesChannelUnit is false for COUNT (dimensionless) and VARIANCE (unit²).
func fieldConfigForNumeric(qm *NominalQueryModel, displayName string, carriesChannelUnit bool) *data.FieldConfig {
	cfg := &data.FieldConfig{DisplayNameFromDS: displayName}
	if !carriesChannelUnit {
		return cfg
	}
	cfg.Unit = mapToGrafanaUnit(qm.ChannelUnit)
	return cfg
}

// capTimes caps times at end: a last bucket that runs past the range still belongs
// on the chart, so it is drawn at end. Times ascend, so only the tail is scanned.
func capTimes(times []time.Time, end time.Time) {
	for i := len(times) - 1; i >= 0 && !end.IsZero() && times[i].After(end); i-- {
		times[i] = end
	}
}

// naturalCompare orders strings with digit runs compared by value, so "2" sorts before "10".
// Other text compares without regard to case, as the query editor's natural sort does.
func naturalCompare(a, b string) int {
	isDigit := func(c byte) bool { return c >= '0' && c <= '9' }
	run := func(s string, digits bool) string {
		n := 0
		for n < len(s) && isDigit(s[n]) == digits {
			n++
		}
		return s[:n]
	}
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		digits := isDigit(a[i])
		ra, rb := run(a[i:], digits), run(b[j:], isDigit(b[j]))
		i, j = i+len(ra), j+len(rb)
		var c int
		if digits && isDigit(rb[0]) {
			ta, tb := strings.TrimLeft(ra, "0"), strings.TrimLeft(rb, "0")
			c = cmp.Or(cmp.Compare(len(ta), len(tb)), strings.Compare(ta, tb))
		} else {
			c = strings.Compare(strings.ToLower(ra), strings.ToLower(rb))
		}
		if c != 0 {
			return c
		}
	}
	// The string with nothing left comes first, whatever its total length.
	return cmp.Or(cmp.Compare(len(a)-i, len(b)-j), cmp.Compare(len(a), len(b)), strings.Compare(a, b))
}
