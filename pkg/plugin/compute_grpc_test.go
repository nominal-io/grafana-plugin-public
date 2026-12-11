package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	computev1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/compute/v1"
	"github.com/palantir/pkg/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// fakeComputeService answers each input with answer, unless fail fails the call first, and records
// each request and its authorization header.
type fakeComputeService struct {
	computev1.UnimplementedComputeServiceServer
	answer func(ctx context.Context, in *computev1.ExecutionInput) *computev1.ComputationOutcomeWithUnits
	fail   func(in *computev1.ExecutionInput) error

	mu       sync.Mutex
	requests []*computev1.BatchComputeWithUnitsRequest
	auth     []string
}

func (f *fakeComputeService) BatchComputeWithUnits(ctx context.Context, req *computev1.BatchComputeWithUnitsRequest) (*computev1.BatchComputeWithUnitsResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	f.requests, f.auth = append(f.requests, req), append(f.auth, md.Get("authorization")...)
	var err error
	if f.fail != nil {
		err = f.fail(req.GetInputs()[0])
	}
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	resp := &computev1.BatchComputeWithUnitsResponse{}
	for _, in := range req.GetInputs() {
		resp.Results = append(resp.Results, f.answer(ctx, in))
	}
	return resp, nil
}

// failTimes fails the first n calls with err, or every call when n is 0.
func failTimes(n int, err error) func(*computev1.ExecutionInput) error {
	calls := 0
	return func(*computev1.ExecutionInput) error {
		calls++
		if n == 0 || calls <= n {
			return err
		}
		return nil
	}
}

// inputs returns every input sent, with samples apart from the rest.
func (f *fakeComputeService) inputs() (samples, others []*computev1.ExecutionInput) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, req := range f.requests {
		for _, in := range req.GetInputs() {
			if in.GetComputation().GetSelection() != nil {
				samples = append(samples, in)
			} else {
				others = append(others, in)
			}
		}
	}
	return samples, others
}

// withComputeService serves ds's gRPC compute calls from service. When ds has a mockComputeService
// bridge, service answers only whole-array queries and samples, and the mock the rest.
func withComputeService(t *testing.T, ds *Datasource, service *fakeComputeService) *Datasource {
	t.Helper()
	conn := newInMemoryConn(t, func(s *grpc.Server) { computev1.RegisterComputeServiceServer(s, service) })
	client := computev1.NewComputeServiceClient(conn)
	if bridge, ok := ds.computeGRPC.(conjureComputeBridge); ok {
		client = arraysApart{ComputeServiceClient: bridge, arrays: client}
	}
	ds.computeGRPC = client
	return ds
}

// arraysApart sends calls for whole arrays and samples to arrays.
type arraysApart struct {
	computev1.ComputeServiceClient
	arrays computev1.ComputeServiceClient
}

func (a arraysApart) BatchComputeWithUnits(ctx context.Context, req *computev1.BatchComputeWithUnitsRequest, opts ...grpc.CallOption) (*computev1.BatchComputeWithUnitsResponse, error) {
	c := req.GetInputs()[0].GetComputation()
	if c.GetSelection() != nil || c.GetSeriesSummary().GetInput().GetArray() != nil {
		return a.arrays.BatchComputeWithUnits(ctx, req, opts...)
	}
	return a.ComputeServiceClient.BatchComputeWithUnits(ctx, req, opts...)
}

// answerArrays answers samples with an array of length elements, or with no value for a negative
// length, and whole-array queries with result.
func answerArrays(length int, result *computev1.ComputationOutcomeWithUnits) func(context.Context, *computev1.ExecutionInput) *computev1.ComputationOutcomeWithUnits {
	return func(_ context.Context, in *computev1.ExecutionInput) *computev1.ComputationOutcomeWithUnits {
		if in.GetComputation().GetSelection() == nil {
			return result
		}
		if length < 0 {
			return sampleOutcome(0, &computev1.ComputeValue{Kind: &computev1.ComputeValue_Array{Array: &computev1.ComputeValueArray{}}})
		}
		values := make([]*computev1.NullableComputeValue, length)
		for i := range values {
			values[i] = &computev1.NullableComputeValue{Kind: &computev1.NullableComputeValue_Value{Value: &computev1.ComputeValue{
				Kind: &computev1.ComputeValue_Scalar{Scalar: &computev1.ScalarValue{Kind: &computev1.ScalarValue_Float64Value{Float64Value: 1}}}}}}
		}
		return sampleOutcome(1, &computev1.ComputeValue{Kind: &computev1.ComputeValue_Array{Array: &computev1.ComputeValueArray{Values: values}}})
	}
}

func success(result *computev1.ComputationResult) *computev1.ComputationOutcomeWithUnits {
	return &computev1.ComputationOutcomeWithUnits{Outcome: &computev1.ComputationOutcome{Kind: &computev1.ComputationOutcome_Success{Success: result}}}
}

func sampleOutcome(seconds int64, value *computev1.ComputeValue) *computev1.ComputationOutcomeWithUnits {
	return success(&computev1.ComputationResult{Kind: &computev1.ComputationResult_ValueSample{ValueSample: &computev1.OptionalValueSampleResult{
		Sample: &computev1.ValueSample{Timestamp: protoTimestamp(time.Unix(seconds, 0)), Value: value}}}})
}

// arrayOutcome answers a whole-array query like createMockArrayComputeResult.
func arrayOutcome[T float64 | string](rows ...[]T) *computev1.ComputationOutcomeWithUnits {
	binary, isEnum := createTestArrowArray(rows)
	shape := computev1.ArrowResultShape_ARROW_RESULT_SHAPE_NUMERIC_ARRAY_BUCKETS
	if isEnum {
		shape = computev1.ArrowResultShape_ARROW_RESULT_SHAPE_CATEGORICAL_ARRAY_BUCKETS
	}
	return success(&computev1.ComputationResult{Kind: &computev1.ComputationResult_Arrow{Arrow: &computev1.ArrowResult{IpcStream: binary, Shape: shape}}})
}

func failureOutcome(code int32, errorType string) *computev1.ComputationOutcomeWithUnits {
	return &computev1.ComputationOutcomeWithUnits{Outcome: &computev1.ComputationOutcome{Kind: &computev1.ComputationOutcome_Failure{
		Failure: &computev1.ComputationFailure{ErrorType: errorType, HttpStatusCode: code}}}}
}

// sameProto reports whether got equals the message want holds as protojson.
func sameProto(t *testing.T, got proto.Message, want string) bool {
	t.Helper()
	expected := got.ProtoReflect().New().Interface()
	if err := protojson.Unmarshal([]byte(want), expected); err != nil {
		t.Fatalf("want: %v", err)
	}
	return proto.Equal(got, expected)
}

// wholeArrayQuery is a saved All query on joints in a dataset.
func wholeArrayQuery(refID, dataType string) backend.DataQuery {
	return backend.DataQuery{RefID: refID, TimeRange: backend.TimeRange{From: arrayBase, To: arrayBase.Add(time.Hour)}, MaxDataPoints: 100,
		JSON: mustMarshal(NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "joints", ChannelDataType: dataType, ArrayAllElements: true})}
}

// gRPC compute requests name the source as the Conjure requests do: the data scope and, for a run,
// the asset ahead of the user's rows.
func TestGRPCDatasetSources(t *testing.T) {
	site := TagFilter{Key: "site", Operator: tagOpIn, Values: []string{"a", "a", "b"}}
	notB := TagFilter{Key: "bay", Operator: tagOpNotIn, Values: []string{"2"}}
	in := func(key, values string) string {
		return `{"in":{"key":{"literal":"` + key + `"},"values":{"literal":{"values":[` + values + `]}}}}`
	}
	notIn := `{"notIn":{"key":{"literal":"bay"},"values":{"literal":{"values":[{"literal":"2"}]}}}}`
	and := func(left, right string) string { return `{"and":{"left":` + left + `,"right":` + right + `}}` }
	siteRow := in("site", `{"literal":"a"},{"literal":"b"}`)
	for _, tt := range []struct {
		name, want string
		model      NominalQueryModel
	}{
		{"dataset", `{"dataSource":{"literal":"ri.catalog.main.dataset.1"}}`,
			NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1"}},
		{"dataset with rows", `{"filter":{"input":{"dataSource":{"literal":"ri.catalog.main.dataset.1"}},"predicate":` + and(siteRow, notIn) + `}}`,
			NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", TagFilters: []TagFilter{site, notB}}},
		{"asset", `{"filter":{"input":{"asset":{"literal":"ri.scout.main.asset.1"}},"predicate":` + in("DATA_SCOPE", `{"literal":"primary"}`) + `}}`,
			NominalQueryModel{AssetRid: "ri.scout.main.asset.1", DataScopeName: "primary"}},
		{"run with an asset", `{"filter":{"input":{"run":{"literal":"ri.scout.main.run.1"}},"predicate":` +
			and(in("ASSET_RID", `{"literal":"ri.scout.main.asset.1"}`), and(in("DATA_SCOPE", `{"literal":"primary"}`), siteRow)) + `}}`,
			NominalQueryModel{RunRid: "ri.scout.main.run.1", AssetRid: "ri.scout.main.asset.1", DataScopeName: "primary", TagFilters: []TagFilter{site}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := grpcDataset(tt.model); !sameProto(t, got, tt.want) {
				t.Errorf("dataset = %s\nwant %s", protojson.Format(got), tt.want)
			}
		})
	}
}

// Tag filter rows become a balanced tree of ands: every row is still a leaf, in order, under ands
// alone, so the rows mean the same, and the depth grows with log2 of the row count.
func TestGRPCDatasetFilterTree(t *testing.T) {
	for _, n := range []int{1, 2, 3, 60, 200} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			rows := make([]TagFilter, n)
			for i := range rows {
				rows[i] = TagFilter{Key: fmt.Sprintf("k%d", i), Operator: []string{tagOpIn, tagOpNotIn}[i%2], Values: []string{"v"}}
			}
			var keys []string
			var walk func(p *computev1.TagPredicateExpression) int
			walk = func(p *computev1.TagPredicateExpression) int {
				switch {
				case p.GetAnd() != nil:
					return 1 + max(walk(p.GetAnd().GetLeft()), walk(p.GetAnd().GetRight()))
				case p.GetIn() != nil:
					keys = append(keys, tagOpIn+" "+p.GetIn().GetKey().GetLiteral())
				case p.GetNotIn() != nil:
					keys = append(keys, tagOpNotIn+" "+p.GetNotIn().GetKey().GetLiteral())
				default:
					t.Fatalf("unexpected predicate %s", protojson.Format(p))
				}
				return 0
			}
			depth := walk(grpcDataset(NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", TagFilters: rows}).GetFilter().GetPredicate())
			var want []string
			for _, r := range rows {
				want = append(want, r.Operator+" "+r.Key)
			}
			if !slices.Equal(keys, want) {
				t.Errorf("leaves = %v, want %v", keys, want)
			}
			if wantDepth := bits.Len(uint(n - 1)); depth != wantDepth {
				t.Errorf("depth = %d, want %d", depth, wantDepth)
			}
		})
	}
}

// A saved All query reads the last array of each bucket, one bucket per data point, under the
// caller's credentials and request ID, and its frames come from the raw Arrow bytes. The looked-up
// type routes it, whatever type was saved.
func TestWholeArrayQueryOverGRPC(t *testing.T) {
	for _, tt := range []struct {
		dataType, saved, arm string
		seriesType           api.SeriesDataType_Value
		result               *computev1.ComputationOutcomeWithUnits
		want                 []any
	}{
		{ChannelDataTypeDoubleArray, "numeric", "numeric", api.SeriesDataType_DOUBLE_ARRAY, arrayOutcome([]float64{1, 2}), []any{1.0, 2.0}},
		{ChannelDataTypeStringArray, "string", "categorical", api.SeriesDataType_STRING_ARRAY, arrayOutcome([]string{"a", "b"}), []any{"a", "b"}},
	} {
		t.Run(tt.dataType, func(t *testing.T) {
			tt.result.Units = &computev1.ComputationUnits{Kind: &computev1.ComputationUnits_Single{Single: &computev1.ComputedUnit{Kind: &computev1.ComputedUnit_Symbol{Symbol: "m"}}}}
			service := &fakeComputeService{answer: answerArrays(2, tt.result)}
			metadata := &mockChannelMetadata{types: map[string]api.SeriesDataType_Value{"ri.catalog.main.dataset.1/joints": tt.seriesType}}
			ds := withComputeService(t, withCatalog(&Datasource{settings: testDatasourceSettings(), channelMetadata: metadata}), service)
			// The index, aggregations and split keys an All query still holds play no part.
			query := wholeArrayQuery("A", tt.saved)
			query.JSON = json.RawMessage(`{"datasetRid":"ri.catalog.main.dataset.1","channel":"joints","channelDataType":"` + tt.saved +
				`","arrayAllElements":true,"arrayIndex":"x","aggregations":["MAX"],"splitByTags":["vehicle"]}`)
			resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{query}))
			if err != nil {
				t.Fatal(err)
			}
			a := resp.Responses["A"]
			if a.Error != nil || len(a.Frames) != 1 || len(a.Frames[0].Fields) != 3 {
				t.Fatalf("response = %+v, want one frame with time and two elements", a)
			}
			for i, f := range a.Frames[0].Fields[1:] {
				if got := f.At(0); !equalValue(got, tt.want[i]) {
					t.Errorf("%s = %v, want %v", f.Name, got, tt.want[i])
				}
			}
			if meta := a.Frames[0].Meta; meta != nil && slices.ContainsFunc(meta.Notices, func(n data.Notice) bool { return n.Severity == data.NoticeSeverityInfo }) {
				t.Errorf("notices = %v, want no element notice", meta.Notices)
			}
			samples, arrays := service.inputs()
			if len(samples) != 1 || len(arrays) != 1 {
				t.Fatalf("samples = %d, whole-array inputs = %d; want one each", len(samples), len(arrays))
			}
			sel := `{"seriesSelection":{"name":{"literal":"joints"},"dataset":{"dataSource":{"literal":"ri.catalog.main.dataset.1"}}}}`
			series := `{"array":{"` + tt.arm + `":{"tagSelection":{"input":` + sel + `,"keys":{"keys":{"literal":{}}}}}}}`
			want := `{"seriesSummary":{"input":` + series + `,"outputFormat":"COMPUTE_OUTPUT_FORMAT_ARROW","summarization":{"bucketCount":{"bucketCount":100}}}}`
			in := arrays[0]
			if !sameProto(t, in.GetComputation(), want) {
				t.Errorf("computation = %s\nwant %s", protojson.Format(in.GetComputation()), want)
			}
			if _, err := uuid.ParseUUID(in.GetRequestId()); err != nil || in.GetStart().GetSeconds() != arrayBase.Unix() || in.GetEnd().GetSeconds() != arrayBase.Add(time.Hour).Unix() {
				t.Errorf("request id = %q, start = %v, end = %v; want a UUID and the query range", in.GetRequestId(), in.GetStart(), in.GetEnd())
			}
			if service.auth[0] != "Bearer test-key" {
				t.Errorf("authorization = %q, want the API key", service.auth[0])
			}
		})
	}
}

func equalValue(got, want any) bool {
	if p, ok := got.(*float64); ok && p != nil {
		return *p == want
	}
	if p, ok := got.(*string); ok && p != nil {
		return *p == want
	}
	return got == want
}

// failArrays fails whole-array calls as failTimes does, and lets samples through.
func failArrays(n int, err error) func(*computev1.ExecutionInput) error {
	fail := failTimes(n, err)
	return func(in *computev1.ExecutionInput) error {
		if in.GetComputation().GetSelection() != nil {
			return nil
		}
		return fail(in)
	}
}

// Per-query failures map as Conjure ones do. Failed calls map through the gRPC status, and only a
// call that got no answer is killed, since cancelling the call does not stop the query.
func TestComputeQueryErrors(t *testing.T) {
	numeric := backend.DataQuery{RefID: "A", TimeRange: wholeArrayQuery("A", "").TimeRange,
		JSON: mustMarshal(NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "temp", ChannelDataType: ChannelDataTypeNumeric})}
	for _, tt := range []struct {
		name       string
		result     *computev1.ComputationOutcomeWithUnits
		err        error
		wantStatus backend.Status
		wantError  string
		wantCalls  int
		wantKill   bool
	}{
		{"asset not found", failureOutcome(404, "Scout:AssetNotFound"), nil, backend.StatusNotFound, "Asset `` not found.", 1, false},
		{"read quota", failureOutcome(429, "Compute:ReadQuotaExceeded"), nil, backend.StatusTooManyRequests, "Nominal's read quota for this account was used up.", 1, false},
		{"throttled", nil, status.Error(codes.ResourceExhausted, "Too many concurrent queries"), backend.StatusTooManyRequests,
			"Batch compute failed: Too many Nominal queries are running at once for this account.", 2, false},
		{"busy", nil, status.Error(codes.Unavailable, "draining"), backend.Status(http.StatusServiceUnavailable), "Batch compute failed: Nominal is busy. Retry shortly.", 2, false},
		{"signed out", nil, status.Error(codes.Unauthenticated, "token expired"), backend.StatusUnauthorized, "Batch compute failed: Unauthenticated token expired", 1, false},
		{"forbidden", nil, status.Error(codes.PermissionDenied, "no access"), backend.StatusForbidden, "Batch compute failed: PermissionDenied no access", 1, false},
		{"server timeout", nil, status.Error(codes.DeadlineExceeded, "too slow"), backend.StatusTimeout, "Compute query timed out after 60s. Narrow the time range.", 1, true},
	} {
		for kind, query := range map[string]backend.DataQuery{"whole array": wholeArrayQuery("A", ChannelDataTypeDoubleArray), "numeric": numeric} {
			t.Run(tt.name+" "+kind, func(t *testing.T) {
				service := &fakeComputeService{answer: answerArrays(2, tt.result)}
				if tt.err != nil {
					service.fail = failArrays(0, tt.err)
				}
				conjure := &mockComputeService{}
				ds := onlyComputeService(t, withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: conjure, kill: killCoalescer{interval: time.Millisecond}}), service)
				resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{query}))
				if err != nil {
					t.Fatal(err)
				}
				a := resp.Responses["A"]
				if a.Error == nil || a.Status != tt.wantStatus || !strings.Contains(a.Error.Error(), tt.wantError) {
					t.Errorf("response = %d %v, want %d containing %q", a.Status, a.Error, tt.wantStatus, tt.wantError)
				}
				if _, calls := service.inputs(); len(calls) != tt.wantCalls {
					t.Errorf("compute calls = %d, want %d", len(calls), tt.wantCalls)
				}
				assertKill(t, conjure, tt.wantKill, service.lastArrayRequestID)
			})
		}
	}
}

func (f *fakeComputeService) lastArrayRequestID() string {
	_, arrays := f.inputs()
	return arrays[len(arrays)-1].GetRequestId()
}

// assertKill checks that exactly one kill of the request ID went out when wantKill, and none otherwise.
func assertKill(t *testing.T, conjure *mockComputeService, wantKill bool, requestID func() string) {
	t.Helper()
	if !wantKill {
		// The coalescer flushes within a millisecond, so a queued kill would have been sent.
		time.Sleep(50 * time.Millisecond)
		if kills := conjure.killCallsSnapshot(); len(kills) != 0 {
			t.Errorf("kills = %v, want none after Nominal answered", kills)
		}
		return
	}
	waitForCondition(t, 2*time.Second, func() bool { return len(conjure.killCallsSnapshot()) == 1 })
	if kill := conjure.killCallsSnapshot()[0]; len(kill.ids) != 1 || kill.ids[0].String() != requestID() {
		t.Errorf("kill ids = %v, want %s", kill.ids, requestID())
	}
}

// sampleInput is a sample of a struct channel in a dataset.
func sampleInput() []*computev1.ExecutionInput {
	qm := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "pose"}
	return []*computev1.ExecutionInput{executionInput(sampleSpec(qm, ChannelDataTypeStruct), backend.TimeRange{From: time.Unix(1, 0), To: time.Unix(2, 0)}, uuid.NewUUID())}
}

// A call Nominal answered as throttled or busy is retried once, and nothing else is: not the size
// limit, a timeout, or a rejection.
func TestBatchComputeGRPCRetries(t *testing.T) {
	ok := sampleOutcome(1, &computev1.ComputeValue{Kind: &computev1.ComputeValue_Object{Object: &computev1.StructuredObject{}}})
	huge := sampleOutcome(1, &computev1.ComputeValue{Kind: &computev1.ComputeValue_Scalar{Scalar: &computev1.ScalarValue{
		Kind: &computev1.ScalarValue_StringValue{StringValue: strings.Repeat("a", maxComputeResponseBytes)}}}})
	throttled, busy := status.Error(codes.ResourceExhausted, "Too many concurrent queries"), status.Error(codes.Unavailable, "draining")
	for _, tt := range []struct {
		name       string
		answer     *computev1.ComputationOutcomeWithUnits
		fail       func(*computev1.ExecutionInput) error
		wantStatus int   // the HTTP status of the error, 0 for none
		wantIs     error // an error the result wraps, if any
		wantCalls  int
		wantKill   bool
	}{
		{"throttled once", ok, failTimes(1, throttled), 0, nil, 2, false},
		{"throttled twice", ok, failTimes(0, throttled), http.StatusTooManyRequests, nil, 2, false},
		{"busy once", ok, failTimes(1, busy), 0, nil, 2, false},
		{"busy twice", ok, failTimes(0, busy), http.StatusServiceUnavailable, nil, 2, false},
		{"too large", huge, nil, http.StatusRequestEntityTooLarge, errResponseTooLarge, 1, false},
		{"server timeout", ok, failTimes(0, status.Error(codes.DeadlineExceeded, "too slow")), 0, context.DeadlineExceeded, 1, true},
		{"forbidden", ok, failTimes(0, status.Error(codes.PermissionDenied, "no access")), http.StatusForbidden, nil, 1, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			service := &fakeComputeService{answer: func(context.Context, *computev1.ExecutionInput) *computev1.ComputationOutcomeWithUnits {
				return tt.answer
			}, fail: tt.fail}
			ds := withComputeService(t, &Datasource{}, service)
			_, err := ds.batchComputeGRPC(context.Background(), "token", sampleInput())
			wantErr := tt.wantStatus != 0 || tt.wantIs != nil
			if (err != nil) != wantErr || extractErrorDetails(err).Status != tt.wantStatus || (tt.wantIs != nil && !errors.Is(err, tt.wantIs)) {
				t.Errorf("error = %v (status %d), want status %d wrapping %v", err, extractErrorDetails(err).Status, tt.wantStatus, tt.wantIs)
			}
			if samples, _ := service.inputs(); len(samples) != tt.wantCalls {
				t.Errorf("calls = %d, want %d", len(samples), tt.wantCalls)
			}
			if got := needsKill(context.Background(), err); got != tt.wantKill {
				t.Errorf("needsKill = %v, want %v", got, tt.wantKill)
			}
		})
	}
}

// A deadline that passes while a throttled call waits for its retry ends the call as a timeout.
func TestBatchComputeGRPCDeadlineDuringRetryWait(t *testing.T) {
	service := &fakeComputeService{fail: failTimes(0, status.Error(codes.ResourceExhausted, "Too many concurrent queries"))}
	ds := withComputeService(t, &Datasource{}, service)
	ctx, cancel := context.WithTimeout(context.Background(), computeRetryDelay/5)
	defer cancel()
	_, err := ds.batchComputeGRPC(ctx, "token", sampleInput())
	if !errors.Is(err, context.DeadlineExceeded) || !needsKill(ctx, err) {
		t.Errorf("error = %v, want the deadline, and a kill", err)
	}
	if samples, _ := service.inputs(); len(samples) != 1 {
		t.Errorf("calls = %d, want 1", len(samples))
	}
}

// A connection that fails before Nominal answers is a 502 with the transport's message, like SQL. It
// is not retried, and the call is killed in case it reached Nominal.
func TestBatchComputeGRPCConnectionFailure(t *testing.T) {
	calls := 0
	dead, err := grpc.NewClient("127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			calls++
			return invoker(ctx, method, req, reply, cc, opts...)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dead.Close() })
	ds := &Datasource{computeGRPC: computev1.NewComputeServiceClient(dead)}
	_, err = ds.batchComputeGRPC(context.Background(), "token", sampleInput())
	failed := nominalErrorResponse("Loading a sample failed", err, true)
	if failed.Status != backend.StatusBadGateway || !strings.Contains(failed.Error.Error(), "Loading a sample failed: connection error") {
		t.Errorf("response = %d %v, want a 502 with the connection error", failed.Status, failed.Error)
	}
	if calls != 1 || !needsKill(context.Background(), err) {
		t.Errorf("calls = %d, needsKill = %v; want 1 and a kill", calls, needsKill(context.Background(), err))
	}
}

// With a base URL the gRPC client cannot use, a sample fails with the client's reason.
func TestChannelSampleUnusableBaseURL(t *testing.T) {
	const baseURL = "http://nominal.internal/api"
	_, dialErr := dialNominalGRPC(baseURL, "")
	if dialErr == nil {
		t.Fatalf("%s must be unusable for gRPC", baseURL)
	}
	instance, err := NewDatasource(context.Background(), backend.DataSourceInstanceSettings{JSONData: []byte(`{"baseUrl":"` + baseURL + `"}`)})
	if err != nil {
		t.Fatal(err)
	}
	sample := callResourceAndCapture(t, instance.(*Datasource), &backend.CallResourceRequest{Path: "channel-sample", Method: http.MethodPost, Body: mustMarshal(
		channelSampleRequest{Source: tagSearchSource{DatasetRid: "ri.catalog.main.dataset.1"}, Channel: "pose", ChannelDataType: "struct", From: 1, To: 2})})
	var body struct{ Error string }
	_ = json.Unmarshal(sample.Body, &body)
	if sample.Status != http.StatusBadRequest || !strings.Contains(body.Error, dialErr.Error()) {
		t.Errorf("sample = %d %q, want 400 containing %q", sample.Status, body.Error, dialErr)
	}
}

// In sign-in mode a sample carries the signed-in user's token.
func TestChannelSampleUsesSignIn(t *testing.T) {
	answer := sampleOutcome(1, &computev1.ComputeValue{Kind: &computev1.ComputeValue_Object{Object: &computev1.StructuredObject{}}})
	service := &fakeComputeService{answer: func(context.Context, *computev1.ExecutionInput) *computev1.ComputationOutcomeWithUnits { return answer }}
	ds := withComputeService(t, withCatalog(newOAuthTestDatasource("oauth-sample", "https://unused.test", http.DefaultClient)), service)
	ctx := oauthTestContext("alice")
	ds.oauthSessions.putSession(oauthUser(ctx), &oauthSession{accessToken: "alice-token", expiry: time.Now().Add(time.Hour)})
	resp := callResourceWithContext(t, ctx, ds, &backend.CallResourceRequest{Path: "channel-sample", Method: http.MethodPost, Body: mustMarshal(
		channelSampleRequest{Source: tagSearchSource{DatasetRid: "ri.catalog.main.dataset.1"}, Channel: "pose", ChannelDataType: "struct", From: 1, To: 2})})
	if resp.Status != http.StatusOK || len(service.auth) != 1 || service.auth[0] != "Bearer alice-token" {
		t.Errorf("status = %d, authorization = %q; want 200 with alice's token", resp.Status, service.auth)
	}
}

// A result the plugin cannot read is the plugin's error, not Nominal's.
func TestWholeArrayUnexpectedResult(t *testing.T) {
	service := &fakeComputeService{answer: answerArrays(2, success(&computev1.ComputationResult{}))}
	ds := withComputeService(t, withCatalog(&Datasource{settings: testDatasourceSettings()}), service)
	resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{wholeArrayQuery("A", ChannelDataTypeDoubleArray)}))
	if err != nil {
		t.Fatal(err)
	}
	a := resp.Responses["A"]
	if a.Status != backend.StatusInternal || a.ErrorSource != backend.ErrorSourcePlugin || a.Error == nil || !strings.Contains(a.Error.Error(), "unexpected compute result") {
		t.Errorf("response = %d %q %v, want a plugin 500 naming the unexpected result", a.Status, a.ErrorSource, a.Error)
	}
}

// A response past the size limit fails at once with the 400 the user can act on, and only its own
// query fails.
func TestWholeArrayResponseSizeLimit(t *testing.T) {
	huge := success(&computev1.ComputationResult{Kind: &computev1.ComputationResult_Arrow{Arrow: &computev1.ArrowResult{
		IpcStream: make([]byte, maxComputeResponseBytes), Shape: computev1.ArrowResultShape_ARROW_RESULT_SHAPE_NUMERIC_ARRAY_BUCKETS}}})
	service := &fakeComputeService{answer: answerArrays(2, huge)}
	conjure := &mockComputeService{}
	conjure.batchComputeResponse.Results = []computeapi.ComputeWithUnitsResult{createMockArrowComputeResult([]float64{1})}
	ds := withComputeService(t, withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: conjure, kill: killCoalescer{interval: time.Millisecond}}), service)
	numeric := backend.DataQuery{RefID: "A", TimeRange: wholeArrayQuery("A", "").TimeRange,
		JSON: mustMarshal(NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "temp", ChannelDataType: ChannelDataTypeNumeric})}
	resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{numeric, wholeArrayQuery("B", ChannelDataTypeDoubleArray)}))
	if err != nil {
		t.Fatal(err)
	}
	if a := resp.Responses["A"]; a.Error != nil || len(a.Frames) != 1 {
		t.Errorf("A: error = %v, frames = %d; want one frame", a.Error, len(a.Frames))
	}
	want := "The response from Nominal was too large. Narrow the time range or lower Max data points."
	if b := resp.Responses["B"]; b.Error == nil || b.Status != backend.StatusBadRequest || b.ErrorSource != backend.ErrorSourceDownstream || b.Error.Error() != want {
		t.Errorf("B: %d %s %v, want a downstream 400 %q", b.Status, b.ErrorSource, b.Error, want)
	}
	if _, arrays := service.inputs(); len(arrays) != 1 {
		t.Errorf("whole-array calls = %d, want 1 with no retry", len(arrays))
	}
	assertKill(t, conjure, false, nil)
}

// Cancelling the query ends the call, and the query is killed by its request ID.
func TestWholeArrayCancelKills(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	service := &fakeComputeService{answer: func(callCtx context.Context, in *computev1.ExecutionInput) *computev1.ComputationOutcomeWithUnits {
		if in.GetComputation().GetSelection() != nil {
			return answerArrays(2, nil)(callCtx, in)
		}
		close(started)
		<-callCtx.Done()
		return nil
	}}
	conjure := &mockComputeService{}
	ds := withComputeService(t, withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: conjure, kill: killCoalescer{interval: time.Millisecond}}), service)
	go func() {
		<-started
		cancel()
	}()
	resp := newTestQueryExecution(ds, nil).Execute(ctx, []backend.DataQuery{wholeArrayQuery("A", ChannelDataTypeDoubleArray)})
	if a := resp.Responses["A"]; a.Error == nil {
		t.Errorf("response = %+v, want an error", a)
	}
	assertKill(t, conjure, true, service.lastArrayRequestID)
}

// In sign-in mode an All query and its length check carry the signed-in user's token.
func TestWholeArrayQueryUsesSignIn(t *testing.T) {
	service := &fakeComputeService{answer: answerArrays(2, arrayOutcome([]float64{1}))}
	ds := newOAuthTestDatasource("oauth-arrays", "https://unused.test", http.DefaultClient)
	ds = withComputeService(t, withCatalog(ds), service)
	ctx := oauthTestContext("alice")
	ds.oauthSessions.putSession(oauthUser(ctx), &oauthSession{accessToken: "alice-token", expiry: time.Now().Add(time.Hour)})
	resp, err := ds.QueryData(ctx, &backend.QueryDataRequest{
		PluginContext: backend.PluginContext{DataSourceInstanceSettings: &ds.settings},
		Queries:       []backend.DataQuery{wholeArrayQuery("A", ChannelDataTypeDoubleArray)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if a := resp.Responses["A"]; a.Error != nil {
		t.Fatal(a.Error)
	}
	if len(service.auth) != 2 || service.auth[0] != "Bearer alice-token" || service.auth[1] != "Bearer alice-token" {
		t.Errorf("authorization = %q, want alice's token on the length check and the query", service.auth)
	}
}
