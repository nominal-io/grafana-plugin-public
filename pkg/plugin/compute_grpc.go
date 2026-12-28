package plugin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	unitsapi "github.com/nominal-io/nominal-api-go/scout/units/api"
	computev1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/compute/v1"
	nominaltime "github.com/nominal-io/nominal-api-protos-go/nominal/protos/types/time"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/uuid"
	"github.com/palantir/witchcraft-go-error"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// maxComputeResponseBytes bounds a compute response. gRPC checks it before it reads the message.
const maxComputeResponseBytes = 64 << 20

// errResponseTooLarge carries a 4xx status, so the request is not killed: Nominal has finished it.
var errResponseTooLarge = werror.Error("The response from Nominal was too large. Narrow the time range or lower Max data points.",
	werror.SafeParam("statusCode", http.StatusRequestEntityTooLarge))

// computeRetryDelay is how long a throttled or unavailable call waits before its one retry, as the
// Conjure client does.
const computeRetryDelay = 250 * time.Millisecond

// batchComputeGRPC runs inputs on the gRPC compute service and returns one outcome per input. Like the
// Conjure client, it retries a call Nominal answered as throttled or busy once.
func (d *Datasource) batchComputeGRPC(ctx context.Context, token bearertoken.Token, inputs []*computev1.ExecutionInput) ([]*computev1.ComputationOutcomeWithUnits, error) {
	req := &computev1.BatchComputeWithUnitsRequest{Inputs: inputs}
	for retried := false; ; retried = true {
		// Only a status the server sent comes with trailers.
		var trailer metadata.MD
		resp, err := d.computeGRPC.BatchComputeWithUnits(withBearerToken(ctx, token), req,
			grpc.MaxCallRecvMsgSize(maxComputeResponseBytes), grpc.Trailer(&trailer))
		if err == nil {
			return resp.GetResults(), nil
		}
		answered := len(trailer) > 0
		if !answered && streamReset(ctx, err) {
			log.DefaultLogger.FromContext(ctx).Warn("Compute call was reset before Nominal answered; not retrying", "error", err, "queryCount", len(inputs))
			st := status.Convert(err)
			// The call may still be running on Nominal.
			return nil, errors.Join(errNoAnswer, &apiError{Status: http.StatusInternalServerError, ErrorCode: st.Code().String(), ErrorName: st.Message()})
		}
		err = computeGRPCError(err, answered)
		if retried || !retryable(err) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(computeRetryDelay):
		}
	}
}

// streamReset reports a call that ended without an answer and not by the caller: the server or a
// proxy reset the stream. gRPC reports a reset as Internal, or as Canceled for the CANCEL code.
func streamReset(ctx context.Context, err error) bool {
	code := status.Code(err)
	return code == codes.Internal || (code == codes.Canceled && ctx.Err() == nil)
}

// conjureComputeTTL is how long a data source keeps using the Conjure compute service after gRPC
// compute answered Unimplemented.
const conjureComputeTTL = 5 * time.Minute

// computeOnConjure reports whether this data source's calls go to the Conjure compute service, because
// its local server did not serve gRPC compute.
func (d *Datasource) computeOnConjure() bool {
	return time.Now().UnixNano() < d.conjureComputeUntil.Load()
}

// fallBackToConjure reports whether a call that failed with err should run on the Conjure compute
// service instead, and remembers that for conjureComputeTTL. Nominal Desktop builds before 0.11.0
// serve compute only there, so this applies only to an http base URL on a loopback IP address.
func (d *Datasource) fallBackToConjure(ctx context.Context, err error) bool {
	var apiErr *apiError
	if !d.loopbackHTTP || !errors.As(err, &apiErr) || apiErr.ErrorCode != codes.Unimplemented.String() {
		return false
	}
	now := time.Now()
	until := d.conjureComputeUntil.Load()
	// Only the call that moves the data source over logs it, so this logs at most once per TTL.
	if d.conjureComputeUntil.CompareAndSwap(until, now.Add(conjureComputeTTL).UnixNano()) && now.UnixNano() >= until {
		log.DefaultLogger.FromContext(ctx).Warn("The local Nominal server does not serve compute over gRPC; compute queries use its HTTP API", "for", conjureComputeTTL)
	}
	return true
}

// retryable reports a 429 or 503. The size limit error is a 413, and a failed connection a 502.
func retryable(err error) bool {
	s := extractErrorDetails(err).Status
	return s == http.StatusTooManyRequests || s == http.StatusServiceUnavailable
}

// errNoAnswer marks a failed call that may still be running on Nominal.
var errNoAnswer = errors.New("Nominal did not answer") //nolint:staticcheck // joined to a status error

// needsKill reports whether a compute call may still be running on Nominal: the caller cancelled,
// the deadline passed, or the call got no answer.
func needsKill(ctx context.Context, err error) bool {
	return ctx.Err() != nil || (err != nil && (extractErrorDetails(err).Status == 0 || errors.Is(err, errNoAnswer)))
}

// computeGRPCError turns a gRPC status into the errors the Conjure compute client returns, so both
// map to the same responses and kills. answered is whether the server sent the status.
func computeGRPCError(err error, answered bool) error {
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	switch st.Code() {
	case codes.Canceled:
		return fmt.Errorf("%w: %s", context.Canceled, st.Message())
	case codes.DeadlineExceeded:
		return fmt.Errorf("%w: %s", context.DeadlineExceeded, st.Message())
	case codes.Unavailable:
		if answered {
			return &apiError{Status: http.StatusServiceUnavailable, ErrorCode: st.Code().String(), ErrorName: st.Message()}
		}
		// The connection failed, as for SQL, and the call may have reached Nominal.
		return errors.Join(errNoAnswer, &apiError{Status: http.StatusBadGateway, ErrorName: st.Message()})
	case codes.ResourceExhausted:
		if strings.HasPrefix(st.Message(), "grpc: received message larger than max") {
			return errResponseTooLarge
		}
	}
	return &apiError{Status: int(grafanaStatus(st.Code())), ErrorCode: st.Code().String(), ErrorName: st.Message()}
}

// failureError is a query's failure as the Conjure client reports a failed request.
func failureError(f *computev1.ComputationFailure) error {
	return &apiError{Status: int(f.GetHttpStatusCode()), ErrorName: f.GetErrorType()}
}

// executionInput runs spec over timeRange.
func executionInput(spec *computev1.ComputationSpec, timeRange backend.TimeRange, requestID uuid.UUID) *computev1.ExecutionInput {
	return &computev1.ExecutionInput{
		Computation: spec,
		Start:       protoTimestamp(timeRange.From),
		End:         protoTimestamp(timeRange.To),
		Context:     &computev1.ComputeContext{},
		RequestId:   new(requestID.String()),
	}
}

//nolint:staticcheck // ExecutionInput still takes this timestamp type.
func protoTimestamp(t time.Time) *nominaltime.Timestamp {
	return &nominaltime.Timestamp{Seconds: new(t.Unix()), Nanos: new(int64(t.Nanosecond()))}
}

// computeSpec is the computation for a query that is not a log query, and the range it runs over.
func (e *NominalQueryExecution) computeSpec(qm NominalQueryModel, timeRange backend.TimeRange) (*computev1.ComputationSpec, backend.TimeRange) {
	summary := &computev1.SeriesSummarySpec{
		OutputFormat:  new(computev1.ComputeOutputFormat_COMPUTE_OUTPUT_FORMAT_ARROW),
		Summarization: bucketCount(qm.Points.Count),
	}
	spec := &computev1.ComputationSpec{Kind: &computev1.ComputationSpec_SeriesSummary{SeriesSummary: summary}}
	sel := seriesSelection(qm)
	switch {
	case qm.wholeArray():
		// Array series take no time range filter, so the buckets cover the range as given.
		summary.Input = wholeArraySeries(qm, qm.ChannelDataType)
		return spec, timeRange
	case qm.valueType() == ChannelDataTypeString:
		series := &computev1.CategoricalExpression{Kind: &computev1.CategoricalExpression_TagSelection{TagSelection: &computev1.CategoricalTagSelectionExpression{
			Input: grpcEnumInput(qm, sel), Keys: &computev1.TagKeySet{Keys: stringSet(uniqueStrings(qm.SplitByTags))},
		}}}
		requestRange, aligned := alignedBucketRange(timeRange, qm.Points.Count)
		if aligned {
			start, end := e.bucketFilterBounds(timeRange, requestRange)
			series = &computev1.CategoricalExpression{Kind: &computev1.CategoricalExpression_TimeRangeFilter{TimeRangeFilter: &computev1.CategoricalTimeRangeFilterExpression{
				Input: series, Start: timestampConstant(start), End: timestampConstant(&end),
			}}}
		}
		summary.Input = &computev1.SeriesExpression{Kind: &computev1.SeriesExpression_Categorical{Categorical: series}}
		return spec, requestRange
	}
	splitKeys := make([]*computev1.StringConstant, 0, len(qm.SplitByTags))
	for _, key := range uniqueStrings(qm.SplitByTags) {
		splitKeys = append(splitKeys, stringLiteral(key))
	}
	series := &computev1.NumericExpression{Kind: &computev1.NumericExpression_TagSelection{TagSelection: &computev1.NumericTagSelectionExpression{
		Input: grpcNumericInput(qm, sel), RetainedTagKeys: splitKeys,
	}}}
	if slices.Contains(qm.Aggregations, AggLTTB) {
		summary.Input = &computev1.SeriesExpression{Kind: &computev1.SeriesExpression_Numeric{Numeric: series}}
		summary.Summarization = &computev1.SeriesSummarization{Kind: &computev1.SeriesSummarization_LargestTriangleThreeBuckets{
			LargestTriangleThreeBuckets: &computev1.LargestTriangleThreeBucketsSummary{MaxPointsPerGroup: int32(qm.Points.Count)},
		}}
		return spec, timeRange
	}
	requestRange, aligned := alignedBucketRange(timeRange, qm.Points.Count)
	if aligned {
		start, end := e.bucketFilterBounds(timeRange, requestRange)
		series = &computev1.NumericExpression{Kind: &computev1.NumericExpression_TimeRangeFilter{TimeRangeFilter: &computev1.NumericTimeRangeFilterExpression{
			Input: series, Start: timestampConstant(start), End: timestampConstant(&end),
		}}}
	}
	summary.Input = &computev1.SeriesExpression{Kind: &computev1.SeriesExpression_Numeric{Numeric: series}}
	columns := make([]*computev1.NumericOutputColumn, len(qm.Aggregations))
	for i, agg := range qm.Aggregations {
		statistic := computev1.NumericOutputStatistic(computev1.NumericOutputStatistic_value["NUMERIC_OUTPUT_STATISTIC_"+agg])
		columns[i] = &computev1.NumericOutputColumn{Kind: &computev1.NumericOutputColumn_Statistic{Statistic: statistic}}
	}
	summary.NumericOutput = &computev1.NumericOutputSelection{Columns: &computev1.NumericOutputColumns{Columns: columns}}
	return spec, requestRange
}

func bucketCount(n int) *computev1.SeriesSummarization {
	return &computev1.SeriesSummarization{Kind: &computev1.SeriesSummarization_BucketCount{BucketCount: &computev1.BucketCountSummary{BucketCount: int32(n)}}}
}

// timestampConstant is nil for a nil time, which leaves that side of a time range filter open.
func timestampConstant(t *time.Time) *computev1.TimestampConstant {
	if t == nil {
		return nil
	}
	return &computev1.TimestampConstant{Kind: &computev1.TimestampConstant_Literal{Literal: &computev1.ComputeTimestamp{Seconds: t.Unix(), Nanos: int64(t.Nanosecond())}}}
}

// grpcNumericInput is numericInput for the gRPC compute service.
func grpcNumericInput(qm NominalQueryModel, sel *computev1.SeriesSelection) *computev1.NumericExpression {
	switch qm.ChannelDataType {
	case ChannelDataTypeStruct:
		return &computev1.NumericExpression{Kind: &computev1.NumericExpression_StructField{StructField: &computev1.NumericStructFieldExpression{
			Input: structSeries(sel), Path: []*computev1.StringConstant{stringLiteral(qm.StructFieldPath)},
		}}}
	case ChannelDataTypeDoubleArray:
		return &computev1.NumericExpression{Kind: &computev1.NumericExpression_ArrayIndex{ArrayIndex: &computev1.NumericArrayIndexExpression{
			Input: &computev1.NumericArrayExpression{Kind: &computev1.NumericArrayExpression_SeriesSelection{SeriesSelection: sel}},
			Index: grpcArrayIndex(qm),
		}}}
	}
	return &computev1.NumericExpression{Kind: &computev1.NumericExpression_SeriesSelection{SeriesSelection: sel}}
}

// grpcEnumInput is enumInput for the gRPC compute service.
func grpcEnumInput(qm NominalQueryModel, sel *computev1.SeriesSelection) *computev1.CategoricalExpression {
	switch qm.ChannelDataType {
	case ChannelDataTypeStruct:
		return &computev1.CategoricalExpression{Kind: &computev1.CategoricalExpression_StructField{StructField: &computev1.CategoricalStructFieldExpression{
			Input: structSeries(sel), Path: []*computev1.StringConstant{stringLiteral(qm.StructFieldPath)},
		}}}
	case ChannelDataTypeStringArray:
		return &computev1.CategoricalExpression{Kind: &computev1.CategoricalExpression_ArrayIndex{ArrayIndex: &computev1.CategoricalArrayIndexExpression{
			Input: &computev1.CategoricalArrayExpression{Kind: &computev1.CategoricalArrayExpression_SeriesSelection{SeriesSelection: sel}},
			Index: grpcArrayIndex(qm),
		}}}
	}
	return &computev1.CategoricalExpression{Kind: &computev1.CategoricalExpression_SeriesSelection{SeriesSelection: sel}}
}

func structSeries(sel *computev1.SeriesSelection) *computev1.StructExpression {
	return &computev1.StructExpression{Kind: &computev1.StructExpression_SeriesSelection{SeriesSelection: sel}}
}

// grpcArrayIndex is the query's array index, which finishComputeQuery has checked.
func grpcArrayIndex(qm NominalQueryModel) *computev1.IntegerConstant {
	index, _ := qm.arrayIndex()
	return &computev1.IntegerConstant{Kind: &computev1.IntegerConstant_Literal{Literal: int32(index)}}
}

// wholeArraySeries selects every element of an array channel across every series the source and
// filters keep.
func wholeArraySeries(qm NominalQueryModel, dataType string) *computev1.SeriesExpression {
	sel := seriesSelection(qm)
	if dataType == ChannelDataTypeStringArray {
		return &computev1.SeriesExpression{Kind: &computev1.SeriesExpression_Array{Array: &computev1.ArrayExpression{
			Kind: &computev1.ArrayExpression_Categorical{Categorical: &computev1.CategoricalArrayExpression{
				Kind: &computev1.CategoricalArrayExpression_TagSelection{TagSelection: &computev1.CategoricalArrayTagSelectionExpression{
					Input: &computev1.CategoricalArrayExpression{Kind: &computev1.CategoricalArrayExpression_SeriesSelection{SeriesSelection: sel}},
					Keys:  noTagKeys(),
				}},
			}},
		}}}
	}
	return &computev1.SeriesExpression{Kind: &computev1.SeriesExpression_Array{Array: &computev1.ArrayExpression{
		Kind: &computev1.ArrayExpression_Numeric{Numeric: &computev1.NumericArrayExpression{
			Kind: &computev1.NumericArrayExpression_TagSelection{TagSelection: &computev1.NumericArrayTagSelectionExpression{
				Input: &computev1.NumericArrayExpression{Kind: &computev1.NumericArrayExpression_SeriesSelection{SeriesSelection: sel}},
				Keys:  noTagKeys(),
			}},
		}},
	}}}
}

// noTagKeys groups by no tag, which collapses the series a select can return into one.
func noTagKeys() *computev1.TagKeySet {
	return &computev1.TagKeySet{Keys: stringSet(nil)}
}

func seriesSelection(qm NominalQueryModel) *computev1.SeriesSelection {
	return &computev1.SeriesSelection{Name: stringLiteral(qm.Channel), Dataset: grpcDataset(qm)}
}

// grpcDataset is buildDataset for the gRPC compute service.
func grpcDataset(qm NominalQueryModel) *computev1.DatasetExpression {
	var dataset *computev1.DatasetExpression
	switch {
	case qm.DatasetRid != "":
		dataset = &computev1.DatasetExpression{Kind: &computev1.DatasetExpression_DataSource{DataSource: &computev1.DataSourceReferenceExpression{
			Kind: &computev1.DataSourceReferenceExpression_Literal{Literal: qm.DatasetRid}}}}
	case qm.RunRid != "":
		dataset = &computev1.DatasetExpression{Kind: &computev1.DatasetExpression_Run{Run: &computev1.RunReferenceExpression{
			Kind: &computev1.RunReferenceExpression_Literal{Literal: qm.RunRid}}}}
	default:
		dataset = &computev1.DatasetExpression{Kind: &computev1.DatasetExpression_Asset{Asset: &computev1.AssetReferenceExpression{
			Kind: &computev1.AssetReferenceExpression_Literal{Literal: qm.AssetRid}}}}
	}
	filters := qm.computeTagFilters()
	if len(filters) == 0 {
		return dataset
	}
	leaves := make([]*computev1.TagPredicateExpression, len(filters))
	for i, f := range filters {
		membership := &computev1.TagMembershipExpression{Key: stringLiteral(f.Key), Values: stringSet(uniqueStrings(f.Values))}
		leaves[i] = &computev1.TagPredicateExpression{Kind: &computev1.TagPredicateExpression_In{In: membership}}
		if f.Operator == tagOpNotIn {
			leaves[i] = &computev1.TagPredicateExpression{Kind: &computev1.TagPredicateExpression_NotIn{NotIn: membership}}
		}
	}
	return &computev1.DatasetExpression{Kind: &computev1.DatasetExpression_Filter{Filter: &computev1.DatasetTagFilter{Input: dataset, Predicate: andTree(leaves)}}}
}

// andTree joins predicates with binary ands as a balanced tree, so the request stays shallow:
// its depth grows with log2 of the row count rather than with the count.
func andTree(p []*computev1.TagPredicateExpression) *computev1.TagPredicateExpression {
	if len(p) == 1 {
		return p[0]
	}
	m := len(p) / 2
	return &computev1.TagPredicateExpression{Kind: &computev1.TagPredicateExpression_And{And: &computev1.TagConjunctionExpression{Left: andTree(p[:m]), Right: andTree(p[m:])}}}
}

func stringLiteral(s string) *computev1.StringConstant {
	return &computev1.StringConstant{Kind: &computev1.StringConstant_Literal{Literal: s}}
}

func stringSet(values []string) *computev1.ParameterizedStringSet {
	constants := make([]*computev1.StringConstant, len(values))
	for i, v := range values {
		constants[i] = stringLiteral(v)
	}
	return &computev1.ParameterizedStringSet{Kind: &computev1.ParameterizedStringSet_Literal{Literal: &computev1.ParameterizedStringSetLiteral{Values: constants}}}
}

// outcomeToConjure wraps an outcome in the Conjure result the transform reads.
func outcomeToConjure(o *computev1.ComputationOutcomeWithUnits) (computeapi.ComputeWithUnitsResult, error) {
	var result computeapi.ComputeWithUnitsResult
	if symbol, ok := o.GetUnits().GetKind().(*computev1.ComputationUnits_Single); ok {
		if s, ok := symbol.Single.GetKind().(*computev1.ComputedUnit_Symbol); ok {
			result.UnitResult = computeapi.NewComputeUnitResultFromSingle(computeapi.NewUnitResultFromSuccess(unitsapi.UnitSymbol(s.Symbol)))
		}
	}
	if f := o.GetOutcome().GetFailure(); f != nil {
		result.ComputeResult = computeapi.NewComputeNodeResultFromError(computeapi.ErrorResult{
			ErrorType: computeapi.ErrorType(f.GetErrorType()), Code: computeapi.ErrorCode(f.GetHttpStatusCode())})
		return result, nil
	}
	response, err := resultToConjure(o.GetOutcome().GetSuccess())
	result.ComputeResult = computeapi.NewComputeNodeResultFromSuccess(response)
	return result, err
}

// resultToConjure maps a result to the Conjure response arm that carries the same Arrow stream.
func resultToConjure(r *computev1.ComputationResult) (computeapi.ComputeNodeResponse, error) {
	if grouped := r.GetGrouped(); grouped != nil {
		responses := make([]computeapi.GroupedComputeNodeResponse, len(grouped.GetGroups()))
		for i, group := range grouped.GetGroups() {
			inner, err := resultToConjure(group.GetResult())
			if err != nil {
				return computeapi.ComputeNodeResponse{}, err
			}
			responses[i] = computeapi.GroupedComputeNodeResponse{Grouping: computeapi.NewGroupingFromTagsWithValues(group.GetGrouping().GetTags()), Response: inner}
		}
		return computeapi.NewComputeNodeResponseFromGrouped(computeapi.GroupedComputeNodeResponses{Responses: responses}), nil
	}
	arrow := r.GetArrow()
	stream := arrow.GetIpcStream()
	switch arrow.GetShape() {
	case computev1.ArrowResultShape_ARROW_RESULT_SHAPE_NUMERIC_BUCKETS:
		return computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: stream}), nil
	case computev1.ArrowResultShape_ARROW_RESULT_SHAPE_NUMERIC:
		return computeapi.NewComputeNodeResponseFromArrowNumeric(computeapi.ArrowPlot{ArrowBinary: stream}), nil
	case computev1.ArrowResultShape_ARROW_RESULT_SHAPE_CATEGORICAL_BUCKETS:
		return computeapi.NewComputeNodeResponseFromArrowBucketedEnum(computeapi.ArrowPlot{ArrowBinary: stream}), nil
	case computev1.ArrowResultShape_ARROW_RESULT_SHAPE_NUMERIC_ARRAY_BUCKETS:
		return computeapi.NewComputeNodeResponseFromArray(computeapi.NewArrowArrayPlotFromBucketedNumeric(computeapi.BucketedNumericArrayPlot{ArrowBinary: stream})), nil
	case computev1.ArrowResultShape_ARROW_RESULT_SHAPE_CATEGORICAL_ARRAY_BUCKETS:
		return computeapi.NewComputeNodeResponseFromArray(computeapi.NewArrowArrayPlotFromBucketedEnum(computeapi.BucketedEnumArrayPlot{ArrowBinary: stream})), nil
	}
	return computeapi.ComputeNodeResponse{}, fmt.Errorf("unexpected compute result %T %s", r.GetKind(), arrow.GetShape())
}
