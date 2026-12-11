package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	computev1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/compute/v1"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/safelong"
	"github.com/palantir/pkg/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// conjureComputeBridge serves gRPC compute calls from the data source's mockComputeService, so tests written against
// Conjure requests and responses run the gRPC path. It turns each input into the Conjure request it
// stands for, and the mock's results and errors into gRPC outcomes and statuses.
type conjureComputeBridge struct {
	computev1.ComputeServiceClient
	ds *Datasource
}

func (b conjureComputeBridge) BatchComputeWithUnits(ctx context.Context, req *computev1.BatchComputeWithUnitsRequest, opts ...grpc.CallOption) (*computev1.BatchComputeWithUnitsResponse, error) {
	var conjure computeapi1.BatchComputeWithUnitsRequest
	for _, in := range req.GetInputs() {
		r, err := conjureRequest(in)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "bridge: "+err.Error())
		}
		conjure.Requests = append(conjure.Requests, r)
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	var token bearertoken.Token
	if auth := md.Get("authorization"); len(auth) > 0 {
		token = bearertoken.Token(strings.TrimPrefix(auth[0], "Bearer "))
	}
	mock, ok := b.ds.computeService.(*mockComputeService)
	if !ok {
		return nil, status.Error(codes.Unavailable, "bridge: no mockComputeService")
	}
	resp, err := mock.BatchComputeWithUnits(ctx, token, conjure)
	if err != nil {
		return nil, bridgeStatus(err, opts)
	}
	out := &computev1.BatchComputeWithUnitsResponse{}
	for _, r := range resp.Results {
		o, err := protoOutcome(r)
		if err != nil {
			return nil, status.Error(codes.Internal, "bridge: "+err.Error())
		}
		out.Results = append(out.Results, o)
	}
	return out, nil
}

// bridgeStatus is the status gRPC would report for a Conjure error. A context error or an error
// without an HTTP status stands for a call nothing answered; the rest come with trailers.
func bridgeStatus(err error, opts []grpc.CallOption) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	d := extractErrorDetails(err)
	if d.Status == 0 {
		return status.Error(codes.Unavailable, err.Error())
	}
	for _, o := range opts {
		if t, ok := o.(grpc.TrailerCallOption); ok {
			*t.TrailerAddr = metadata.Pairs("grpc-status-details", "bridge")
		}
	}
	code := map[int]codes.Code{
		http.StatusBadRequest:         codes.InvalidArgument,
		http.StatusUnauthorized:       codes.Unauthenticated,
		http.StatusForbidden:          codes.PermissionDenied,
		http.StatusNotFound:           codes.NotFound,
		http.StatusTooManyRequests:    codes.ResourceExhausted,
		http.StatusServiceUnavailable: codes.Unavailable,
	}[d.Status]
	if code == codes.OK {
		code = codes.Internal
	}
	return status.Error(code, strings.TrimSpace(d.Code+" "+d.Name))
}

// conjureRequest is the Conjure request that in stands for: each proto node becomes the Conjure
// node with the same meaning, and the zero time shift the Conjure builder adds above the tag
// selection of a bucketed series is put back.
func conjureRequest(in *computev1.ExecutionInput) (computeapi1.ComputeNodeRequest, error) {
	s := in.GetComputation().GetSeriesSummary()
	if s == nil {
		return computeapi1.ComputeNodeRequest{}, fmt.Errorf("computation %T", in.GetComputation().GetKind())
	}
	var summarize computeapi1.SummarizeSeries
	if s.GetOutputFormat() == computev1.ComputeOutputFormat_COMPUTE_OUTPUT_FORMAT_ARROW {
		summarize.OutputFormat = new(computeapi.New_OutputFormat(computeapi.OutputFormat_ARROW_V4))
	}
	bucketed := false
	switch k := s.GetSummarization().GetKind().(type) {
	case *computev1.SeriesSummarization_BucketCount:
		bucketed = true
		summarize.Buckets = new(int(k.BucketCount.GetBucketCount()))
	case *computev1.SeriesSummarization_LargestTriangleThreeBuckets:
		strategy := computeapi.NewSummarizationStrategyFromLargestTriangleThreeBuckets(computeapi.LttbStrategy{
			MaxPointsPerGroup: int(k.LargestTriangleThreeBuckets.GetMaxPointsPerGroup())})
		summarize.SummarizationStrategy = &strategy
	default:
		return computeapi1.ComputeNodeRequest{}, fmt.Errorf("summarization %T", k)
	}
	if columns := s.GetNumericOutput().GetColumns(); columns != nil {
		fields := []computeapi.NumericOutputField{}
		for _, c := range columns.GetColumns() {
			name := strings.TrimPrefix(c.GetStatistic().String(), "NUMERIC_OUTPUT_STATISTIC_")
			fields = append(fields, computeapi.New_NumericOutputField(computeapi.NumericOutputField_Value(name)))
		}
		summarize.NumericOutputFields = &fields
	}
	switch k := s.GetInput().GetKind().(type) {
	case *computev1.SeriesExpression_Numeric:
		series, err := conjureNumeric(k.Numeric, bucketed)
		if err != nil {
			return computeapi1.ComputeNodeRequest{}, err
		}
		summarize.Input = computeapi1.NewSeriesFromNumeric(series)
	case *computev1.SeriesExpression_Categorical:
		series, err := conjureEnum(k.Categorical)
		if err != nil {
			return computeapi1.ComputeNodeRequest{}, err
		}
		summarize.Input = computeapi1.NewSeriesFromEnum(series)
	default:
		return computeapi1.ComputeNodeRequest{}, fmt.Errorf("series %T", k)
	}
	id, err := uuid.ParseUUID(in.GetRequestId())
	if err != nil {
		return computeapi1.ComputeNodeRequest{}, err
	}
	return computeapi1.ComputeNodeRequest{
		Start:     conjureTimestamp(in.GetStart().GetSeconds(), in.GetStart().GetNanos()),
		End:       conjureTimestamp(in.GetEnd().GetSeconds(), in.GetEnd().GetNanos()),
		Node:      computeapi1.NewComputableNodeFromSeries(summarize),
		Context:   computeapi1.Context{},
		RequestId: &id,
	}, nil
}

func conjureNumeric(e *computev1.NumericExpression, shifted bool) (computeapi1.NumericSeries, error) {
	switch k := e.GetKind().(type) {
	case *computev1.NumericExpression_TimeRangeFilter:
		input, err := conjureNumeric(k.TimeRangeFilter.GetInput(), shifted)
		start, end := conjureTimestampConstant(k.TimeRangeFilter.GetStart()), conjureTimestampConstant(k.TimeRangeFilter.GetEnd())
		return computeapi1.NewNumericSeriesFromTimeRangeFilter(computeapi1.NumericTimeRangeFilterSeries{Input: input, StartTime: start, EndTime: end}), err
	case *computev1.NumericExpression_TagSelection:
		input, err := conjureNumeric(k.TagSelection.GetInput(), false)
		keys := []computeapi.StringConstant{}
		for _, key := range k.TagSelection.GetRetainedTagKeys() {
			keys = append(keys, computeapi.NewStringConstantFromLiteral(key.GetLiteral()))
		}
		series := computeapi1.NewNumericSeriesFromSelectTags(computeapi1.NumericSelectTagsSeries{Input: input, TagKeys: keys})
		if shifted {
			series = computeapi1.NewNumericSeriesFromTimeShift(computeapi1.NumericTimeShiftSeries{Input: series, Duration: zeroDurationConstant()})
		}
		return series, err
	case *computev1.NumericExpression_SeriesSelection:
		sel, err := conjureSelect(k.SeriesSelection)
		return computeapi1.NewNumericSeriesFromSelectNumeric(sel), err
	case *computev1.NumericExpression_StructField:
		sel, err := conjureSelect(k.StructField.GetInput().GetSeriesSelection())
		return computeapi1.NewNumericSeriesFromExtractFromStruct(computeapi1.ExtractNumericFromStructSeries{
			Input: computeapi1.NewStructSeriesFromSelectStruct(sel), FieldPath: conjureLiterals(k.StructField.GetPath())}), err
	case *computev1.NumericExpression_ArrayIndex:
		sel, err := conjureSelect(k.ArrayIndex.GetInput().GetSeriesSelection())
		return computeapi1.NewNumericSeriesFromSelect1dArrayIndex(computeapi1.SelectIndexFrom1dNumericArraySeries{
			Input: computeapi1.NewNumeric1dArraySeriesFromSelectNumeric1dArray(sel),
			Index: computeapi.NewIntegerConstantFromLiteral(int(k.ArrayIndex.GetIndex().GetLiteral()))}), err
	}
	return computeapi1.NumericSeries{}, fmt.Errorf("numeric %T", e.GetKind())
}

// conjureEnum is conjureNumeric for string series, which are always bucketed.
func conjureEnum(e *computev1.CategoricalExpression) (computeapi1.EnumSeries, error) {
	switch k := e.GetKind().(type) {
	case *computev1.CategoricalExpression_TimeRangeFilter:
		input, err := conjureEnum(k.TimeRangeFilter.GetInput())
		start, end := conjureTimestampConstant(k.TimeRangeFilter.GetStart()), conjureTimestampConstant(k.TimeRangeFilter.GetEnd())
		return computeapi1.NewEnumSeriesFromTimeRangeFilter(computeapi1.EnumTimeRangeFilterSeries{Input: input, StartTime: start, EndTime: end}), err
	case *computev1.CategoricalExpression_TagSelection:
		input, err := conjureEnum(k.TagSelection.GetInput())
		series := computeapi1.NewEnumSeriesFromSelectTags(computeapi1.EnumSelectTagsSeries{Input: input, TagKeys: conjureSetLiterals(k.TagSelection.GetKeys().GetKeys())})
		return computeapi1.NewEnumSeriesFromTimeShift(computeapi1.EnumTimeShiftSeries{Input: series, Duration: zeroDurationConstant()}), err
	case *computev1.CategoricalExpression_SeriesSelection:
		sel, err := conjureSelect(k.SeriesSelection)
		return computeapi1.NewEnumSeriesFromSelectEnum(sel), err
	case *computev1.CategoricalExpression_StructField:
		sel, err := conjureSelect(k.StructField.GetInput().GetSeriesSelection())
		return computeapi1.NewEnumSeriesFromExtractFromStruct(computeapi1.ExtractEnumFromStructSeries{
			Input: computeapi1.NewStructSeriesFromSelectStruct(sel), FieldPath: conjureLiterals(k.StructField.GetPath())}), err
	case *computev1.CategoricalExpression_ArrayIndex:
		sel, err := conjureSelect(k.ArrayIndex.GetInput().GetSeriesSelection())
		return computeapi1.NewEnumSeriesFromSelect1dArrayIndex(computeapi1.SelectIndexFrom1dEnumArraySeries{
			Input: computeapi1.NewEnum1dArraySeriesFromSelectEnum1dArray(sel),
			Index: computeapi.NewIntegerConstantFromLiteral(int(k.ArrayIndex.GetIndex().GetLiteral()))}), err
	}
	return computeapi1.EnumSeries{}, fmt.Errorf("categorical %T", e.GetKind())
}

func conjureSelect(sel *computev1.SeriesSelection) (computeapi1.SelectSeries, error) {
	if sel == nil {
		return computeapi1.SelectSeries{}, errors.New("no series selection")
	}
	dataset, err := conjureDataset(sel.GetDataset())
	return computeapi1.SelectSeries{Name: new(computeapi.NewStringConstantFromLiteral(sel.GetName().GetLiteral())), Dataset: &dataset}, err
}

// conjureDataset rebuilds the Conjure dataset, whose tag predicates are right-folded.
func conjureDataset(d *computev1.DatasetExpression) (computeapi1.Dataset, error) {
	switch k := d.GetKind().(type) {
	case *computev1.DatasetExpression_DataSource:
		return computeapi1.NewDatasetFromSaved(computeapi.SavedDataset{Rid: computeapi.NewStringConstantFromLiteral(k.DataSource.GetLiteral())}), nil
	case *computev1.DatasetExpression_Asset:
		return computeapi1.NewDatasetFromAsset(computeapi.Asset{Rid: computeapi.NewStringConstantFromLiteral(k.Asset.GetLiteral())}), nil
	case *computev1.DatasetExpression_Run:
		return computeapi1.NewDatasetFromRun(computeapi.Run{Rid: computeapi.NewStringConstantFromLiteral(k.Run.GetLiteral())}), nil
	case *computev1.DatasetExpression_Filter:
		input, err := conjureDataset(k.Filter.GetInput())
		if err != nil {
			return input, err
		}
		var leaves []computeapi.TagPredicate
		var walk func(p *computev1.TagPredicateExpression) error
		walk = func(p *computev1.TagPredicateExpression) error {
			switch k := p.GetKind().(type) {
			case *computev1.TagPredicateExpression_And:
				if err := walk(k.And.GetLeft()); err != nil {
					return err
				}
				return walk(k.And.GetRight())
			case *computev1.TagPredicateExpression_In:
				leaves = append(leaves, computeapi.NewTagPredicateFromIn(computeapi.TagIn{
					Key: computeapi.NewStringConstantFromLiteral(k.In.GetKey().GetLiteral()), Values: computeapi.NewStringSetConstantV2FromLiteral(conjureSetLiterals(k.In.GetValues()))}))
			case *computev1.TagPredicateExpression_NotIn:
				leaves = append(leaves, computeapi.NewTagPredicateFromNotIn(computeapi.TagNotIn{
					Key: computeapi.NewStringConstantFromLiteral(k.NotIn.GetKey().GetLiteral()), Values: computeapi.NewStringSetConstantV2FromLiteral(conjureSetLiterals(k.NotIn.GetValues()))}))
			default:
				return fmt.Errorf("tag predicate %T", k)
			}
			return nil
		}
		if err := walk(k.Filter.GetPredicate()); err != nil {
			return input, err
		}
		return computeapi1.NewDatasetFromFilter(computeapi1.FilteredDataset{Input: input, Predicate: andAll(leaves)}), nil
	}
	return computeapi1.Dataset{}, fmt.Errorf("dataset %T", d.GetKind())
}

func conjureLiterals(constants []*computev1.StringConstant) []computeapi.StringConstant {
	out := make([]computeapi.StringConstant, len(constants))
	for i, c := range constants {
		out[i] = computeapi.NewStringConstantFromLiteral(c.GetLiteral())
	}
	return out
}

func conjureSetLiterals(set *computev1.ParameterizedStringSet) []computeapi.StringConstant {
	return conjureLiterals(set.GetLiteral().GetValues())
}

func conjureTimestampConstant(c *computev1.TimestampConstant) *computeapi.TimestampConstant {
	if c == nil {
		return nil
	}
	return new(computeapi.NewTimestampConstantFromLiteral(conjureTimestamp(c.GetLiteral().GetSeconds(), c.GetLiteral().GetNanos())))
}

func conjureTimestamp(seconds, nanos int64) api.Timestamp {
	return api.Timestamp{Seconds: safelong.SafeLong(seconds), Nanos: safelong.SafeLong(nanos)}
}

// protoOutcome is the gRPC outcome for a Conjure result. It reads the result's JSON, which names
// each union arm, and knows the arms the gRPC service has.
func protoOutcome(r computeapi.ComputeWithUnitsResult) (*computev1.ComputationOutcomeWithUnits, error) {
	raw, err := json.Marshal(r.ComputeResult)
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Type    string          `json:"type"`
		Success json.RawMessage `json:"success"`
		Error   struct {
			ErrorType string `json:"errorType"`
			Code      int32  `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	o := &computev1.ComputationOutcomeWithUnits{}
	// A result without units does not marshal.
	if units, err := json.Marshal(r.UnitResult); err == nil {
		var unit struct {
			Single struct {
				Success string `json:"success"`
			} `json:"single"`
		}
		_ = json.Unmarshal(units, &unit)
		if symbol := unit.Single.Success; symbol != "" {
			o.Units = &computev1.ComputationUnits{Kind: &computev1.ComputationUnits_Single{Single: &computev1.ComputedUnit{Kind: &computev1.ComputedUnit_Symbol{Symbol: symbol}}}}
		}
	}
	if parsed.Type == "error" {
		o.Outcome = &computev1.ComputationOutcome{Kind: &computev1.ComputationOutcome_Failure{Failure: &computev1.ComputationFailure{
			ErrorType: parsed.Error.ErrorType, HttpStatusCode: parsed.Error.Code}}}
		return o, nil
	}
	result, err := protoResult(parsed.Success)
	o.Outcome = &computev1.ComputationOutcome{Kind: &computev1.ComputationOutcome_Success{Success: result}}
	return o, err
}

func protoResult(raw json.RawMessage) (*computev1.ComputationResult, error) {
	var arms map[string]json.RawMessage
	var kind string
	if err := json.Unmarshal(raw, &arms); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(arms["type"], &kind); err != nil {
		return nil, err
	}
	arrow := func(shape computev1.ArrowResultShape, body json.RawMessage) (*computev1.ComputationResult, error) {
		var plot struct {
			ArrowBinary []byte `json:"arrowBinary"`
		}
		err := json.Unmarshal(body, &plot)
		return &computev1.ComputationResult{Kind: &computev1.ComputationResult_Arrow{Arrow: &computev1.ArrowResult{Shape: shape, IpcStream: plot.ArrowBinary}}}, err
	}
	switch kind {
	case "arrowBucketedNumeric":
		return arrow(computev1.ArrowResultShape_ARROW_RESULT_SHAPE_NUMERIC_BUCKETS, arms[kind])
	case "arrowNumeric":
		return arrow(computev1.ArrowResultShape_ARROW_RESULT_SHAPE_NUMERIC, arms[kind])
	case "arrowBucketedEnum":
		return arrow(computev1.ArrowResultShape_ARROW_RESULT_SHAPE_CATEGORICAL_BUCKETS, arms[kind])
	case "grouped":
		var g struct {
			Responses []struct {
				Grouping struct {
					TagsWithValues map[string]string `json:"tagsWithValues"`
				} `json:"grouping"`
				Response json.RawMessage `json:"response"`
			} `json:"responses"`
		}
		if err := json.Unmarshal(arms[kind], &g); err != nil {
			return nil, err
		}
		grouped := &computev1.GroupedComputationResults{}
		for _, r := range g.Responses {
			inner, err := protoResult(r.Response)
			if err != nil {
				return nil, err
			}
			grouped.Groups = append(grouped.Groups, &computev1.GroupedComputationResult{Grouping: &computev1.ResultGrouping{Tags: r.Grouping.TagsWithValues}, Result: inner})
		}
		return &computev1.ComputationResult{Kind: &computev1.ComputationResult_Grouped{Grouped: grouped}}, nil
	}
	return nil, fmt.Errorf("no gRPC result for the %q arm", kind)
}
