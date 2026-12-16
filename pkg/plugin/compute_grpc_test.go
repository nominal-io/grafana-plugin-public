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

func withComputeService(t *testing.T, ds *Datasource, service *fakeComputeService) *Datasource {
	t.Helper()
	conn := newInMemoryConn(t, func(s *grpc.Server) { computev1.RegisterComputeServiceServer(s, service) })
	ds.computeGRPC = computev1.NewComputeServiceClient(conn)
	return ds
}

func success(result *computev1.ComputationResult) *computev1.ComputationOutcomeWithUnits {
	return &computev1.ComputationOutcomeWithUnits{Outcome: &computev1.ComputationOutcome{Kind: &computev1.ComputationOutcome_Success{Success: result}}}
}

func sampleOutcome(seconds int64, value *computev1.ComputeValue) *computev1.ComputationOutcomeWithUnits {
	return success(&computev1.ComputationResult{Kind: &computev1.ComputationResult_ValueSample{ValueSample: &computev1.OptionalValueSampleResult{
		Sample: &computev1.ValueSample{Timestamp: protoTimestamp(time.Unix(seconds, 0)), Value: value}}}})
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
