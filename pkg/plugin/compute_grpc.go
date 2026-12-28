package plugin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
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

// maxComputeResponseBytes bounds a whole-array or sample response. gRPC checks it before it reads
// the message.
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
		err = computeGRPCError(err, len(trailer) > 0)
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

// wholeArraySpec reads every element of an array channel, the last array in each of the query's buckets.
// Array series take no time range filter, so the buckets cover the range as given.
func wholeArraySpec(qm NominalQueryModel) *computev1.ComputationSpec {
	return &computev1.ComputationSpec{Kind: &computev1.ComputationSpec_SeriesSummary{SeriesSummary: &computev1.SeriesSummarySpec{
		Input:        wholeArraySeries(qm, qm.ChannelDataType),
		OutputFormat: new(computev1.ComputeOutputFormat_COMPUTE_OUTPUT_FORMAT_ARROW),
		Summarization: &computev1.SeriesSummarization{Kind: &computev1.SeriesSummarization_BucketCount{
			BucketCount: &computev1.BucketCountSummary{BucketCount: int32(qm.Points.Count)},
		}},
	}}}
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

// outcomeToConjure wraps a whole-array outcome in the Conjure result the transform reads.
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
	arrow := o.GetOutcome().GetSuccess().GetArrow()
	var plot computeapi.ArrowArrayPlot
	switch arrow.GetShape() {
	case computev1.ArrowResultShape_ARROW_RESULT_SHAPE_NUMERIC_ARRAY_BUCKETS:
		plot = computeapi.NewArrowArrayPlotFromBucketedNumeric(computeapi.BucketedNumericArrayPlot{ArrowBinary: arrow.GetIpcStream()})
	case computev1.ArrowResultShape_ARROW_RESULT_SHAPE_CATEGORICAL_ARRAY_BUCKETS:
		plot = computeapi.NewArrowArrayPlotFromBucketedEnum(computeapi.BucketedEnumArrayPlot{ArrowBinary: arrow.GetIpcStream()})
	default:
		return result, fmt.Errorf("unexpected compute result %T %s", o.GetOutcome().GetSuccess().GetKind(), arrow.GetShape())
	}
	result.ComputeResult = computeapi.NewComputeNodeResultFromSuccess(computeapi.NewComputeNodeResponseFromArray(plot))
	return result, nil
}
