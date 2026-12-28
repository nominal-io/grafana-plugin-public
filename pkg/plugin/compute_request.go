package plugin

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	runapi "github.com/nominal-io/nominal-api-go/scout/run/api"
	"github.com/palantir/pkg/safelong"
)

const logPageSize = 1000

// buildComputeRequest constructs a ComputeNodeRequest from query model and time range.
func (e *NominalQueryExecution) buildComputeRequest(qm NominalQueryModel, timeRange backend.TimeRange) computeapi1.ComputeNodeRequest {
	seriesPlan, requestRange := e.buildSeriesPlan(qm, timeRange)
	node := computeapi1.NewComputableNodeFromSeries(seriesPlan)

	return computeapi1.ComputeNodeRequest{
		Start:   timestampFromTime(requestRange.From),
		End:     timestampFromTime(requestRange.To),
		Node:    node,
		Context: computeapi1.Context{},
	}
}

// alignedBucketRange returns a range of n buckets that covers timeRange and starts
// on a multiple of the bucket width, so bucket end times sit on a fixed grid.
func alignedBucketRange(timeRange backend.TimeRange, n int) (aligned backend.TimeRange, ok bool) {
	from, to := timeRange.From.UnixNano(), timeRange.To.UnixNano()
	// to-from <= 0 also catches a range too long for int64 nanoseconds. Every width
	// divides 0, so with to at the epoch the loop below would never end.
	if n < 2 || to-from <= 0 || to == 0 {
		return timeRange, false
	}
	// Size n-1 buckets to the range so n still cover it after start rounds down.
	width := (to - from + int64(n) - 2) / int64(n-1)
	alignStart := func(width int64) int64 { return from - ((from%width)+width)%width }
	start := alignStart(width)
	// A bucket that starts exactly at to would hold only a sample at to, so keep to inside a bucket.
	for (to-start)%width == 0 {
		width++
		start = alignStart(width)
	}
	// The aligned end always lies past to, so an end at or before to means it overflowed.
	end := start + int64(n)*width
	if end <= to {
		return timeRange, false
	}
	return backend.TimeRange{From: time.Unix(0, start), To: time.Unix(0, end)}, true
}

// bucketFilterBounds returns the time range filter for a request widened to requestRange.
// Dashboards keep whole edge buckets so edge values hold steady as the range moves. The
// request end is inclusive and starts a bucket of its own, so they stop 1 ns before it.
// Alerts evaluate exactly their window. A nil start leaves the filter open at the start.
func (e *NominalQueryExecution) bucketFilterBounds(timeRange, requestRange backend.TimeRange) (start *time.Time, end time.Time) {
	if e.fromAlert {
		return &timeRange.From, timeRange.To
	}
	return nil, requestRange.To.Add(-1)
}

// conjureBucketFilterBounds is bucketFilterBounds as Conjure timestamp constants.
func (e *NominalQueryExecution) conjureBucketFilterBounds(timeRange, requestRange backend.TimeRange) (start, end *computeapi.TimestampConstant) {
	literal := func(t time.Time) *computeapi.TimestampConstant {
		return new(computeapi.NewTimestampConstantFromLiteral(timestampFromTime(t)))
	}
	from, to := e.bucketFilterBounds(timeRange, requestRange)
	if from != nil {
		start = literal(*from)
	}
	return start, literal(to)
}

// buildSeriesPlan builds the full summarized series for a channel kind: it owns both the
// series shape and its summarization strategy, so adding a new channel kind is a single
// case here rather than coordinated edits across separate series/summarization helpers.
func (e *NominalQueryExecution) buildSeriesPlan(qm NominalQueryModel, timeRange backend.TimeRange) (computeapi1.SummarizeSeries, backend.TimeRange) {
	// A bare select can come back grouped by tags (ASSET_RID and DATA_SCOPE for an asset);
	// selectTags([]) collapses the result to a single series.
	selectSeries := computeapi1.SelectSeries{
		Name:    new(computeapi.NewStringConstantFromLiteral(qm.Channel)),
		Dataset: new(buildDataset(qm)),
	}
	noTagKeys := []computeapi.StringConstant{}
	splitKeys := uniqueStringConstants(qm.SplitByTags)
	arrowFormat := computeapi.New_OutputFormat(computeapi.OutputFormat_ARROW_V4)

	switch qm.valueType() {
	case ChannelDataTypeString:
		selected := computeapi1.NewEnumSeriesFromSelectTags(computeapi1.EnumSelectTagsSeries{
			Input:   enumInput(qm, selectSeries),
			TagKeys: splitKeys,
		})
		enumTimeShiftSeries := computeapi1.EnumTimeShiftSeries{
			Input:    selected,
			Duration: zeroDurationConstant(),
		}
		enumSeries := computeapi1.NewEnumSeriesFromTimeShift(enumTimeShiftSeries)
		buckets := qm.Points.Count
		requestRange, aligned := alignedBucketRange(timeRange, buckets)
		if aligned {
			start, end := e.conjureBucketFilterBounds(timeRange, requestRange)
			enumSeries = computeapi1.NewEnumSeriesFromTimeRangeFilter(computeapi1.EnumTimeRangeFilterSeries{Input: enumSeries, StartTime: start, EndTime: end})
		}
		series := computeapi1.NewSeriesFromEnum(enumSeries)

		return computeapi1.SummarizeSeries{
			Input:        series,
			Buckets:      &buckets,
			OutputFormat: &arrowFormat,
		}, requestRange

	case ChannelDataTypeLog:
		logSeries := computeapi1.NewLogSeriesFromSelectTags(computeapi1.LogSelectTagsSeries{
			Input:   computeapi1.NewLogSeriesFromSelectLogs(selectSeries),
			TagKeys: noTagKeys,
		})
		if operator := logFilterOperator(qm); operator != nil {
			logSeries = computeapi1.NewLogSeriesFromFilter(computeapi1.LogFilterSeries{Input: logSeries, Operator: *operator})
		}
		series := computeapi1.NewSeriesFromLog(logSeries)

		pageRange, cursor := logPageRange(timeRange, qm)
		pageStrategy := computeapi.NewPageStrategyFromPageInfo(logPageInfo(qm.ScrollNewer, cursor, cmp.Or(qm.logPageSize, logPageSize)))
		summarizationStrategy := computeapi.NewSummarizationStrategyFromPage(pageStrategy)
		return computeapi1.SummarizeSeries{
			Input:                 series,
			SummarizationStrategy: &summarizationStrategy,
		}, pageRange

	default:
		selected := computeapi1.NewNumericSeriesFromSelectTags(computeapi1.NumericSelectTagsSeries{
			Input:   numericInput(qm, selectSeries),
			TagKeys: splitKeys,
		})
		if slices.Contains(qm.Aggregations, AggLTTB) {
			series := computeapi1.NewSeriesFromNumeric(selected)
			strategy := computeapi.NewSummarizationStrategyFromLargestTriangleThreeBuckets(computeapi.LttbStrategy{MaxPointsPerGroup: qm.Points.Count})
			return computeapi1.SummarizeSeries{Input: series, SummarizationStrategy: &strategy, OutputFormat: &arrowFormat}, timeRange
		}
		numericTimeShiftSeries := computeapi1.NumericTimeShiftSeries{
			Input:    selected,
			Duration: zeroDurationConstant(),
		}
		numericSeries := computeapi1.NewNumericSeriesFromTimeShift(numericTimeShiftSeries)
		buckets := qm.Points.Count
		requestRange, aligned := alignedBucketRange(timeRange, buckets)
		if aligned {
			start, end := e.conjureBucketFilterBounds(timeRange, requestRange)
			numericSeries = computeapi1.NewNumericSeriesFromTimeRangeFilter(computeapi1.NumericTimeRangeFilterSeries{Input: numericSeries, StartTime: start, EndTime: end})
		}
		series := computeapi1.NewSeriesFromNumeric(numericSeries)

		outputFields := numericOutputFields(qm.Aggregations)
		return computeapi1.SummarizeSeries{
			Input:               series,
			Buckets:             &buckets,
			OutputFormat:        &arrowFormat,
			NumericOutputFields: &outputFields,
		}, requestRange
	}
}

// numericInput returns the numeric series a query reads: the channel, one field of a struct
// channel, or one element of an array channel. Rows where the field is missing or not a number,
// or the array has no element at the index, are left out.
func numericInput(qm NominalQueryModel, sel computeapi1.SelectSeries) computeapi1.NumericSeries {
	switch qm.ChannelDataType {
	case ChannelDataTypeStruct:
		return computeapi1.NewNumericSeriesFromExtractFromStruct(computeapi1.ExtractNumericFromStructSeries{
			Input:     computeapi1.NewStructSeriesFromSelectStruct(sel),
			FieldPath: structFieldPath(qm),
		})
	case ChannelDataTypeDoubleArray:
		return computeapi1.NewNumericSeriesFromSelect1dArrayIndex(computeapi1.SelectIndexFrom1dNumericArraySeries{
			Input: computeapi1.NewNumeric1dArraySeriesFromSelectNumeric1dArray(sel),
			Index: arrayIndexConstant(qm),
		})
	}
	return computeapi1.NewNumericSeriesFromSelectNumeric(sel)
}

// enumInput returns the string series a query reads: the channel, one field of a struct channel,
// or one element of an array channel.
func enumInput(qm NominalQueryModel, sel computeapi1.SelectSeries) computeapi1.EnumSeries {
	switch qm.ChannelDataType {
	case ChannelDataTypeStruct:
		return computeapi1.NewEnumSeriesFromExtractFromStruct(computeapi1.ExtractEnumFromStructSeries{
			Input:     computeapi1.NewStructSeriesFromSelectStruct(sel),
			FieldPath: structFieldPath(qm),
		})
	case ChannelDataTypeStringArray:
		return computeapi1.NewEnumSeriesFromSelect1dArrayIndex(computeapi1.SelectIndexFrom1dEnumArraySeries{
			Input: computeapi1.NewEnum1dArraySeriesFromSelectEnum1dArray(sel),
			Index: arrayIndexConstant(qm),
		})
	}
	return computeapi1.NewEnumSeriesFromSelectEnum(sel)
}

// arrayIndexConstant is the query's array index, which finishComputeQuery has checked.
func arrayIndexConstant(qm NominalQueryModel) computeapi.IntegerConstant {
	index, _ := qm.arrayIndex()
	return computeapi.NewIntegerConstantFromLiteral(index)
}

func structFieldPath(qm NominalQueryModel) []computeapi.StringConstant {
	return []computeapi.StringConstant{computeapi.NewStringConstantFromLiteral(qm.StructFieldPath)}
}

// computeTagFilters returns every row sent to Compute: the reserved rows of an asset or
// run source, then the user's rows.
func (qm NominalQueryModel) computeTagFilters() []TagFilter {
	if qm.DatasetRid != "" {
		return qm.datasetTagFilters()
	}
	reserved := []TagFilter{{Key: string(computeapi.ReservedTagKey_DATA_SCOPE), Operator: tagOpIn, Values: []string{qm.DataScopeName}}}
	// Without the asset row a run's other assets merge into the series.
	if qm.RunRid != "" && qm.AssetRid != "" {
		reserved = append([]TagFilter{{Key: string(computeapi.ReservedTagKey_ASSET_RID), Operator: tagOpIn, Values: []string{qm.AssetRid}}}, reserved...)
	}
	return append(reserved, qm.datasetTagFilters()...)
}

// tagFiltersContradict reports whether the rows sent to Compute can match no series. An asset
// source also checks its own ASSET_RID tag, which Compute applies through the dataset, not a row.
func (qm NominalQueryModel) tagFiltersContradict() bool {
	rows := qm.computeTagFilters()
	if qm.DatasetRid == "" && qm.AssetRid != "" {
		rows = append(rows, TagFilter{Key: string(computeapi.ReservedTagKey_ASSET_RID), Operator: tagOpIn, Values: []string{qm.AssetRid}})
	}
	return contradictoryTagFilters(rows)
}

// uniqueStringConstants returns the values as literal constants, dropping repeats and keeping order.
func uniqueStringConstants(values []string) []computeapi.StringConstant {
	unique := uniqueStrings(values)
	constants := make([]computeapi.StringConstant, len(unique))
	for i, v := range unique {
		constants[i] = computeapi.NewStringConstantFromLiteral(v)
	}
	return constants
}

// uniqueStrings drops repeated values, keeping order.
func uniqueStrings(values []string) []string {
	unique := make([]string, 0, len(values))
	seen := make(map[string]bool, len(values))
	for _, v := range values {
		if !seen[v] {
			seen[v] = true
			unique = append(unique, v)
		}
	}
	return unique
}

// buildDataset selects a saved dataset directly, or an asset's or a run's series
// restricted to one data scope.
//
// The scope predicate belongs on the Dataset: outside selectTags([]) the server
// rejects it, and without it an asset with several scopes merges every scope into
// one series.
func buildDataset(qm NominalQueryModel) computeapi1.Dataset {
	filters := qm.computeTagFilters()
	var dataset computeapi1.Dataset
	switch {
	case qm.DatasetRid != "":
		dataset = computeapi1.NewDatasetFromSaved(computeapi.SavedDataset{Rid: computeapi.NewStringConstantFromLiteral(qm.DatasetRid)})
	case qm.RunRid != "":
		dataset = computeapi1.NewDatasetFromRun(computeapi.Run{Rid: computeapi.NewStringConstantFromLiteral(qm.RunRid)})
	default:
		dataset = computeapi1.NewDatasetFromAsset(computeapi.Asset{Rid: computeapi.NewStringConstantFromLiteral(qm.AssetRid)})
	}
	if len(filters) == 0 {
		return dataset
	}
	return computeapi1.NewDatasetFromFilter(computeapi1.FilteredDataset{Input: dataset, Predicate: andAll(tagFilterPredicates(filters))})
}

// tagFilterPredicates maps = to TagIn and != to TagNotIn, dropping repeated values.
func tagFilterPredicates(filters []TagFilter) []computeapi.TagPredicate {
	predicates := make([]computeapi.TagPredicate, 0, len(filters))
	for _, f := range filters {
		values := uniqueStringConstants(f.Values)
		key := computeapi.NewStringConstantFromLiteral(f.Key)
		set := computeapi.NewStringSetConstantV2FromLiteral(values)
		if f.Operator == tagOpNotIn {
			predicates = append(predicates, computeapi.NewTagPredicateFromNotIn(computeapi.TagNotIn{Key: key, Values: set}))
		} else {
			predicates = append(predicates, computeapi.NewTagPredicateFromIn(computeapi.TagIn{Key: key, Values: set}))
		}
	}
	return predicates
}

// logFilterOperator ANDs the tag rows and the message search into one operator, or
// returns nil when there is nothing to filter. The server rejects an empty and, and
// a single child needs no wrapper.
func logFilterOperator(qm NominalQueryModel) *computeapi.LogFilterOperator {
	var children []computeapi.LogFilterOperator
	for _, f := range qm.filterRows() {
		// An empty character class matches nothing, so a `=` row with no values matches no line.
		regex := `[^\s\S]`
		switch {
		case f.Operator == tagOpRegex || f.Operator == tagOpNotRegex:
			regex = f.Values[0]
		case len(f.Values) > 0:
			quoted := make([]string, len(f.Values))
			for i, v := range f.Values {
				quoted[i] = regexp.QuoteMeta(v)
			}
			regex = "^(?:" + strings.Join(quoted, "|") + ")$"
		}
		child := computeapi.NewLogFilterOperatorFromArg(computeapi.LogArgFilterOperator{
			Key:      computeapi.NewStringConstantFromLiteral(f.Key),
			Operator: computeapi.LogRegexFilterOperator{Regex: regex},
		})
		if f.Operator == tagOpNotIn || f.Operator == tagOpNotRegex {
			child = computeapi.NewLogFilterOperatorFromNot(child)
		}
		children = append(children, child)
	}
	if qm.LogSearch != "" {
		if qm.LogSearchMode == logSearchRegex {
			children = append(children, computeapi.NewLogFilterOperatorFromRegexFilter(computeapi.LogRegexFilterOperator{Regex: qm.LogSearch}))
		} else {
			children = append(children, computeapi.NewLogFilterOperatorFromExactMatchCaseInsensitiveFilter(computeapi.LogExactMatchCaseInsensitiveFilter{Token: qm.LogSearch}))
		}
	}
	switch len(children) {
	case 0:
		return nil
	case 1:
		return &children[0]
	}
	and := computeapi.NewLogFilterOperatorFromAnd(children)
	return &and
}

// andAll right-folds predicates into nested binary TagAnd nodes.
func andAll(predicates []computeapi.TagPredicate) computeapi.TagPredicate {
	last := len(predicates) - 1
	result := predicates[last]
	for i := last - 1; i >= 0; i-- {
		result = computeapi.NewTagPredicateFromAnd(computeapi.TagAnd{Left: predicates[i], Right: result})
	}
	return result
}

const defaultPointCount = 1000

// maxPointsPerQuery is the Nominal API's per-request point limit.
const maxPointsPerQuery = 10000

type pointBudget struct {
	Count int
	// Notice is set when maxDataPoints was capped.
	Notice string
}

// resolvePointBudget takes Grafana's maxDataPoints as the point count, capped at
// the API limit with a notice. Log queries get no budget.
func resolvePointBudget(channelDataType string, maxDataPoints int64) pointBudget {
	switch {
	case channelDataType == ChannelDataTypeLog:
		return pointBudget{}
	case maxDataPoints > maxPointsPerQuery:
		return pointBudget{
			Count:  maxPointsPerQuery,
			Notice: fmt.Sprintf("Max data points %d is above the Nominal limit, so %d points were requested", maxDataPoints, maxPointsPerQuery),
		}
	case maxDataPoints > 0:
		return pointBudget{Count: int(maxDataPoints)}
	default:
		return pointBudget{Count: defaultPointCount}
	}
}

func numericOutputFields(aggregations []string) []computeapi.NumericOutputField {
	var outputFields []computeapi.NumericOutputField
	for _, agg := range aggregations {
		outputFields = append(outputFields, computeapi.New_NumericOutputField(
			computeapi.NumericOutputField_Value(agg),
		))
	}
	return outputFields
}

func zeroDurationConstant() computeapi1.DurationConstant {
	return computeapi1.NewDurationConstantFromLiteral(runapi.Duration{
		Seconds: safelong.SafeLong(0),
		Nanos:   safelong.SafeLong(0),
	})
}

func timestampFromTime(value time.Time) api.Timestamp {
	return api.Timestamp{
		Seconds: safelong.SafeLong(value.Unix()),
		Nanos:   safelong.SafeLong(value.Nanosecond()),
	}
}

// logPageInfo pages a log query back from the end of its range, or forward from its start on a scroll
// page that reads newer lines. A scroll page that continues from a line pages from that line.
func logPageInfo(newer bool, cursor *logCursor, size int) computeapi.PageInfo {
	info := computeapi.PageInfo{PageSize: -size}
	if newer {
		info.PageSize = size
	}
	if cursor != nil && cursor.serviceID != nil {
		token := computeapi.NewPageTokenFromTimestampAndId(computeapi.TimestampAndId{Timestamp: timestampFromTime(cursor.at), Id: cursor.serviceID})
		info.PageToken = &token
	}
	return info
}
