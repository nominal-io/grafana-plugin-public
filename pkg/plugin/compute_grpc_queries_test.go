package plugin

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	unitsapi "github.com/nominal-io/nominal-api-go/scout/units/api"
	computev1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/compute/v1"
	sqlv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/sql/v1"
	"github.com/palantir/pkg/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var computeTestRange = backend.TimeRange{From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)}

// numericModel is a numeric query on channel in a dataset.
func numericModel(channel string) NominalQueryModel {
	return NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: channel, ChannelDataType: ChannelDataTypeNumeric,
		Aggregations: []string{AggMean}, Points: pointBudget{Count: 100}}
}

// onlyComputeService serves every gRPC compute call of ds from service, with no mock bridge.
func onlyComputeService(t *testing.T, ds *Datasource, service *fakeComputeService) *Datasource {
	t.Helper()
	ds.computeGRPC = nil
	return withComputeService(t, ds, service)
}

// Each gRPC request means what the Conjure request for the same query means: read back into
// Conjure node by node, it is the request the Conjure builder makes.
func TestComputeSpecMatchesConjureRequest(t *testing.T) {
	with := func(change func(*NominalQueryModel)) NominalQueryModel {
		qm := numericModel("temp")
		change(&qm)
		return qm
	}
	allAggregations := []string{AggMean, AggMin, AggMax, AggCount, AggVariance, AggFirstPoint, AggLastPoint}
	var rows []TagFilter
	for i := range 200 {
		operator := tagOpIn
		if i%3 == 0 {
			operator = tagOpNotIn
		}
		rows = append(rows, TagFilter{Key: fmt.Sprintf("k%d", i), Operator: operator, Values: []string{"a", "b", "a"}})
	}
	tests := []struct {
		name      string
		qm        NominalQueryModel
		fromAlert bool
	}{
		{"numeric", numericModel("temp"), false},
		{"all aggregations", with(func(qm *NominalQueryModel) { qm.Aggregations = allAggregations }), false},
		{"lttb", with(func(qm *NominalQueryModel) { qm.Aggregations = []string{AggLTTB} }), false},
		{"string", with(func(qm *NominalQueryModel) { qm.ChannelDataType, qm.Aggregations = ChannelDataTypeString, nil }), false},
		{"struct numeric field", with(func(qm *NominalQueryModel) { qm.ChannelDataType, qm.StructFieldPath = ChannelDataTypeStruct, "pose.x" }), false},
		{"struct string field", with(func(qm *NominalQueryModel) {
			qm.ChannelDataType, qm.StructFieldPath, qm.StructFieldType, qm.Aggregations = ChannelDataTypeStruct, "label", ChannelDataTypeString, nil
		}), false},
		{"numeric array index", with(func(qm *NominalQueryModel) { qm.ChannelDataType, qm.ArrayIndex = ChannelDataTypeDoubleArray, "3" }), false},
		{"string array index", with(func(qm *NominalQueryModel) {
			qm.ChannelDataType, qm.ArrayIndex, qm.Aggregations = ChannelDataTypeStringArray, "1", nil
		}), false},
		{"split", with(func(qm *NominalQueryModel) { qm.SplitByTags = []string{"unit", "vehicle", "unit"} }), false},
		{"split lttb", with(func(qm *NominalQueryModel) { qm.SplitByTags, qm.Aggregations = []string{"unit"}, []string{AggLTTB} }), false},
		{"split string", with(func(qm *NominalQueryModel) {
			qm.SplitByTags, qm.ChannelDataType, qm.Aggregations = []string{"unit"}, ChannelDataTypeString, nil
		}), false},
		{"alert", numericModel("temp"), true},
		{"alert string", with(func(qm *NominalQueryModel) { qm.ChannelDataType, qm.Aggregations = ChannelDataTypeString, nil }), true},
		{"asset", with(func(qm *NominalQueryModel) {
			qm.DatasetRid, qm.AssetRid, qm.DataScopeName = "", "ri.scout.main.asset.1", "scope"
		}), false},
		{"run and asset", with(func(qm *NominalQueryModel) {
			qm.DatasetRid, qm.RunRid, qm.AssetRid, qm.DataScopeName = "", "ri.scout.main.run.1", "ri.scout.main.asset.1", "scope"
		}), false},
		{"200 filter rows", with(func(qm *NominalQueryModel) { qm.TagFilters = rows }), false},
		{"one bucket", with(func(qm *NominalQueryModel) { qm.Points.Count = 1 }), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestQueryExecution(&Datasource{}, nil)
			e.fromAlert = tt.fromAlert
			id := uuid.NewUUID()
			want := e.buildComputeRequest(tt.qm, computeTestRange)
			want.RequestId = &id
			spec, timeRange := e.computeSpec(tt.qm, computeTestRange)
			got, err := conjureRequest(executionInput(spec, timeRange, id))
			if err != nil {
				t.Fatal(err)
			}
			if g, w := mustMarshal(got), mustMarshal(want); string(g) != string(w) {
				t.Errorf("gRPC request read as Conjure:\n%s\nwant\n%s", g, w)
			}
		})
	}
}

// The adapter hands the transform the result the Conjure client would, so each result shape renders
// the same frames, or the same error, over both services.
func TestComputeFramesMatchConjure(t *testing.T) {
	split := numericModel("temp")
	split.SplitByTags, split.Aggregations = []string{"site"}, []string{AggMean, AggMax}
	lttb := numericModel("temp")
	lttb.Aggregations = []string{AggLTTB}
	lttbSplit := lttb
	lttbSplit.SplitByTags = []string{"site"}
	enum := numericModel("state")
	enum.ChannelDataType, enum.Aggregations = ChannelDataTypeString, nil
	multi := numericModel("temp")
	multi.Aggregations = []string{AggMin, AggMean, AggMax}
	raw := computeapi.NewComputeNodeResponseFromArrowNumeric(computeapi.ArrowPlot{ArrowBinary: createTestArrowRawNumeric([]int64{100, 200}, []float64{1, 2})})
	withUnit := createMockArrowComputeResult([]float64{1, 2})
	withUnit.UnitResult = computeapi.NewComputeUnitResultFromSingle(computeapi.NewUnitResultFromSuccess(unitsapi.UnitSymbol("m")))
	tests := []struct {
		name   string
		qm     NominalQueryModel
		result computeapi.ComputeWithUnitsResult
	}{
		{"numeric buckets", numericModel("temp"), createMockArrowComputeResult([]float64{1, 2, 3})},
		{"several aggregations", multi, arrowResult(computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: createTestArrowMultiAgg(
			[]int64{100, 200}, map[string][]float64{"min": {0, 1}, "mean": {1, 2}, "max": {2, 3}})}))},
		{"lttb", lttb, arrowResult(raw)},
		{"string", enum, createMockEnumComputeResult("idle", "busy")},
		{"split", split, arrowResult(computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{
			ArrowBinary: groupedNumericFixture(&testGrouping{tags: groupedTags})}))},
		{"lttb split", lttbSplit, arrowResult(computeapi.NewComputeNodeResponseFromGrouped(computeapi.GroupedComputeNodeResponses{Responses: []computeapi.GroupedComputeNodeResponse{
			{Grouping: computeapi.NewGroupingFromTagsWithValues(map[string]string{"site": "b"}), Response: raw},
			{Grouping: computeapi.NewGroupingFromTagsWithValues(map[string]string{"site": "a"}), Response: raw},
		}}))},
		{"units", numericModel("temp"), withUnit},
		{"failure", numericModel("temp"), createMockErrorResult(404, "Scout:AssetNotFound")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got [2]string
			for i, onConjure := range []bool{false, true} {
				mock := &mockComputeService{batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{Results: []computeapi.ComputeWithUnitsResult{tt.result}}}
				ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mock})
				if onConjure {
					ds.conjureComputeUntil.Store(time.Now().Add(time.Hour).UnixNano())
				}
				var batch queryBatch
				batch.add(preparedQuery{Query: backend.DataQuery{RefID: "A", TimeRange: computeTestRange}, Model: tt.qm})
				got[i] = responseJSON(t, newTestQueryExecution(ds, nil).executeBatchQuery(context.Background(), batch)[0])
				if mock.batchComputeCalls != 1 {
					t.Fatalf("calls = %d, want 1", mock.batchComputeCalls)
				}
			}
			if got[0] != got[1] {
				t.Errorf("over gRPC:\n%s\nover Conjure:\n%s", got[0], got[1])
			}
			if strings.HasPrefix(got[0], "error") != (tt.name == "failure") {
				t.Errorf("response = %s", got[0])
			}
		})
	}
}

func responseJSON(t *testing.T, r backend.DataResponse) string {
	t.Helper()
	if r.Error != nil {
		return fmt.Sprintf("error %d %s %v", r.Status, r.ErrorSource, r.Error)
	}
	b, err := json.Marshal(r.Frames)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Nominal Desktop builds before 0.11.0 do not serve compute over gRPC and answer Unimplemented. For a
// local http base URL the query then runs on the Conjure service, and later calls go there directly
// for a while. Elsewhere Unimplemented is an error, and whole arrays, which only gRPC serves, never
// fall back.
func TestComputeFallsBackToConjureOnALocalServer(t *testing.T) {
	for _, local := range []bool{true, false} {
		t.Run(fmt.Sprintf("local=%v", local), func(t *testing.T) {
			service := &fakeComputeService{fail: failTimes(0, status.Error(codes.Unimplemented, "unknown service nominal.compute.v1.ComputeService"))}
			mock := &mockComputeService{batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
				Results: []computeapi.ComputeWithUnitsResult{createMockArrowComputeResult([]float64{1})}}}
			ds := onlyComputeService(t, withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: mock, loopbackHTTP: local}), service)
			logger := countErrorLogs(t)
			query := func(q backend.DataQuery) backend.DataResponse {
				resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{q}))
				if err != nil {
					t.Fatal(err)
				}
				return resp.Responses[q.RefID]
			}
			numeric := backend.DataQuery{RefID: "A", TimeRange: computeTestRange, JSON: mustMarshal(numericModel("temp"))}
			for range 2 {
				if a := query(numeric); (a.Error == nil) != local || (!local && !strings.Contains(a.Error.Error(), "Unimplemented")) {
					t.Errorf("response = %d %v, want success only for a local server", a.Status, a.Error)
				}
			}
			_, others := service.inputs()
			if wantGRPC, wantConjure := map[bool]int{true: 1, false: 2}[local], map[bool]int{true: 2, false: 0}[local]; len(others) != wantGRPC || mock.batchComputeCalls != wantConjure {
				t.Errorf("gRPC calls = %d, Conjure calls = %d; want %d, %d", len(others), mock.batchComputeCalls, wantGRPC, wantConjure)
			}
			if !local {
				return
			}
			// A chunk that was already in flight when the data source moved does not log again.
			ds.fallBackToConjure(context.Background(), computeGRPCError(service.fail(nil), true))
			if n := logger.warnings.Load(); n != 1 {
				t.Errorf("warnings = %d, want 1 when the data source moved to the HTTP API", n)
			}
			ds.conjureComputeUntil.Store(0)
			if a := query(numeric); a.Error != nil {
				t.Errorf("after the wait: %v", a.Error)
			}
			if _, others := service.inputs(); len(others) != 2 {
				t.Errorf("gRPC calls after the wait = %d, want 2", len(others))
			}
			if n := logger.warnings.Load(); n != 2 {
				t.Errorf("warnings = %d, want 2 after it moved again", n)
			}
			ds.conjureComputeUntil.Store(0)
			if a := query(wholeArrayQuery("B", ChannelDataTypeDoubleArray)); a.Error == nil || mock.batchComputeCalls != 3 {
				t.Errorf("whole array = %v with %d Conjure calls, want an error and no new call", a.Error, mock.batchComputeCalls)
			}
		})
	}
}

// With a base URL the gRPC client cannot use, every compute query but a log query fails with the
// client's reason before anything is sent, and Save & test fails.
func TestComputeUnusableBaseURL(t *testing.T) {
	_, dialErr := dialNominalGRPC("http://nominal.internal/api", "")
	if dialErr == nil {
		t.Fatal("an http base URL off this machine must be unusable for gRPC")
	}
	conjure := &mockComputeService{batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{createMockPagedLogResult([]string{"started"}, []map[string]string{{}}, nil)}}}
	ds := newTestDatasource(testBaseURL, &mockAuthService{}, nil)
	ds.computeService, ds.computeGRPC, ds.grpcErr = conjure, nil, dialErr
	logs := NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", Channel: "events", ChannelDataType: ChannelDataTypeLog}
	resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{
		{RefID: "A", TimeRange: computeTestRange, JSON: mustMarshal(numericModel("temp"))},
		wholeArrayQuery("B", ChannelDataTypeDoubleArray),
		{RefID: "C", TimeRange: computeTestRange, JSON: mustMarshal(logs)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	for _, refID := range []string{"A", "B"} {
		if r := resp.Responses[refID]; r.Status != backend.StatusBadRequest || r.Error == nil || r.Error.Error() != "Compute queries are unavailable: "+dialErr.Error() {
			t.Errorf("%s = %d %v, want a 400 with the client's reason", refID, r.Status, r.Error)
		}
	}
	if c := resp.Responses["C"]; c.Error != nil || conjure.batchComputeCalls != 1 {
		t.Errorf("log query = %v with %d Conjure calls, want frames from one call", c.Error, conjure.batchComputeCalls)
	}
	health, err := ds.CheckHealth(context.Background(), &backend.CheckHealthRequest{PluginContext: backend.PluginContext{DataSourceInstanceSettings: &ds.settings}})
	if err != nil || health.Status != backend.HealthStatusError || !strings.HasSuffix(health.Message, "Compute queries are unavailable: "+dialErr.Error()) {
		t.Errorf("health = %v %v, want an error naming the client's reason", health, err)
	}
}

// A stream the server or a proxy resets before Nominal answers is not retried, since the call may
// have done its work, and it is killed in case it is still running.
func TestComputeStreamResetIsNotRetried(t *testing.T) {
	var calls atomic.Int32
	var requestID atomic.Value
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		var req computev1.BatchComputeWithUnitsRequest
		if len(body) > 5 && proto.Unmarshal(body[5:], &req) == nil {
			requestID.Store(req.GetInputs()[0].GetRequestId())
		}
		// The HTTP/2 server resets the stream with INTERNAL_ERROR.
		panic(http.ErrAbortHandler)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())
	conn, err := grpc.NewClient(strings.TrimPrefix(server.URL, "https://"), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: pool})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	conjure := &mockComputeService{}
	ds := withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: conjure, kill: killCoalescer{interval: time.Millisecond}})
	ds.computeGRPC = computev1.NewComputeServiceClient(conn)

	resp, err := ds.QueryData(context.Background(), newQueryRequest([]backend.DataQuery{{RefID: "A", TimeRange: computeTestRange, JSON: mustMarshal(numericModel("temp"))}}))
	if err != nil {
		t.Fatal(err)
	}
	if a := resp.Responses["A"]; a.Status != backend.StatusInternal || a.Error == nil || !strings.Contains(a.Error.Error(), "RST_STREAM") {
		t.Errorf("response = %d %v, want a 500 naming the reset", a.Status, a.Error)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("calls = %d, want 1", n)
	}
	assertKill(t, conjure, true, func() string { return requestID.Load().(string) })
}

// A response past the size limit fails its own chunk at once with the 400 the user can act on, and
// the other chunks render.
func TestComputeResponseSizeLimit(t *testing.T) {
	small, err := protoOutcome(createMockArrowComputeResult([]float64{1}))
	if err != nil {
		t.Fatal(err)
	}
	huge := success(&computev1.ComputationResult{Kind: &computev1.ComputationResult_Arrow{Arrow: &computev1.ArrowResult{
		IpcStream: make([]byte, maxComputeResponseBytes), Shape: computev1.ArrowResultShape_ARROW_RESULT_SHAPE_NUMERIC_BUCKETS}}})
	service := &fakeComputeService{answer: func(_ context.Context, in *computev1.ExecutionInput) *computev1.ComputationOutcomeWithUnits {
		sel := in.GetComputation().GetSeriesSummary().GetInput().GetNumeric().GetTimeRangeFilter().GetInput().GetTagSelection().GetInput().GetSeriesSelection()
		if sel.GetName().GetLiteral() == "big" {
			return huge
		}
		return small
	}}
	conjure := &mockComputeService{}
	ds := onlyComputeService(t, withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: conjure, kill: killCoalescer{interval: time.Millisecond}}), service)
	queries := make([]backend.DataQuery, maxBatchComputeSubrequests+1)
	for i := range queries {
		channel := "temp"
		if i == maxBatchComputeSubrequests {
			channel = "big"
		}
		queries[i] = backend.DataQuery{RefID: fmt.Sprint(i), TimeRange: computeTestRange, JSON: mustMarshal(numericModel(channel))}
	}
	resp, err := ds.QueryData(context.Background(), newQueryRequest(queries))
	if err != nil {
		t.Fatal(err)
	}
	want := "The response from Nominal was too large. Narrow the time range or lower Max data points."
	for i, q := range queries {
		r := resp.Responses[q.RefID]
		if i < maxBatchComputeSubrequests && (r.Error != nil || len(r.Frames) != 1) {
			t.Errorf("%s: %v, want one frame", q.RefID, r.Error)
		}
		if i == maxBatchComputeSubrequests && (r.Error == nil || r.Status != backend.StatusBadRequest || r.Error.Error() != want) {
			t.Errorf("%s: %d %v, want a 400 %q", q.RefID, r.Status, r.Error, want)
		}
	}
	if n := len(service.requests); n != 2 {
		t.Errorf("calls = %d, want one per chunk with no retry", n)
	}
	assertKill(t, conjure, false, nil)
}

// failingCompute fails every call with err, with no trailers, as a call nothing answered does.
type failingCompute struct {
	computev1.ComputeServiceClient
	err   error
	calls int
}

func (f *failingCompute) BatchComputeWithUnits(context.Context, *computev1.BatchComputeWithUnitsRequest, ...grpc.CallOption) (*computev1.BatchComputeWithUnitsResponse, error) {
	f.calls++
	return nil, f.err
}

// A stream reset with INTERNAL_ERROR or CANCEL while the caller is still waiting is a reset, not the
// caller's cancel: it is logged, not retried, and killed. A cancel from the caller stays a cancel.
func TestComputeStreamResetKinds(t *testing.T) {
	for _, tt := range []struct {
		name      string
		err       error
		cancelled bool
		wantReset bool
	}{
		{"internal reset", status.Error(codes.Internal, "stream terminated by RST_STREAM with error code: INTERNAL_ERROR"), false, true},
		{"cancel reset", status.Error(codes.Canceled, "stream terminated by RST_STREAM with error code: CANCEL"), false, true},
		{"caller cancel", status.Error(codes.Canceled, "context canceled"), true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logger := countErrorLogs(t)
			client := &failingCompute{err: tt.err}
			ds := &Datasource{computeGRPC: client}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tt.cancelled {
				cancel()
			}
			_, err := ds.batchComputeGRPC(ctx, "token", sampleInput())
			if client.calls != 1 || !needsKill(ctx, err) {
				t.Errorf("calls = %d, needsKill = %v; want 1 call and a kill", client.calls, needsKill(ctx, err))
			}
			if got := errors.Is(err, context.Canceled); got == tt.wantReset {
				t.Errorf("error = %v, reported as a cancel = %v", err, got)
			}
			if tt.wantReset && (extractErrorDetails(err).Status != http.StatusInternalServerError || logger.warnings.Load() != 1) {
				t.Errorf("error = %v with %d warnings, want a 500 logged once", err, logger.warnings.Load())
			}
		})
	}
}

// When the gRPC connection fails, Save & test says compute queries fail too, not only SQL.
func TestCheckHealthNamesComputeWhenTheConnectionFails(t *testing.T) {
	dead, err := grpc.NewClient("127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dead.Close() })
	ds := newWorkspaceTestDatasource(t, "http://example", "", &mockWorkspaceService{})
	ds.sqlService = sqlv1.NewSqlServiceClient(dead)
	result, err := ds.CheckHealth(context.Background(), &backend.CheckHealthRequest{PluginContext: backend.PluginContext{DataSourceInstanceSettings: &ds.settings}})
	if err != nil || result.Status != backend.HealthStatusOk || !strings.Contains(result.Message, ". SQL and compute queries will fail: ") {
		t.Errorf("health = %v %v, want OK naming SQL and compute queries", result, err)
	}
}
