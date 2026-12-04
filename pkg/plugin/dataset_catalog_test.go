package plugin

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	sdklog "github.com/grafana/grafana-plugin-sdk-go/backend/log"
	datasetsv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/datasets/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fakeDatasetService answers every call from datasets, or with err, and records each request
// and the last authorization header.
type fakeDatasetService struct {
	datasetsv1.UnimplementedDatasetServiceServer
	datasets []*datasetsv1.Dataset
	// endless keeps returning empty pages with a next-page token after the last dataset.
	endless bool
	// err is returned once failAfter requests have succeeded.
	err       error
	failAfter int
	// cancel, when set, is called by the second request, which then fails as cancelled.
	cancel   context.CancelFunc
	requests []proto.Message
	auth     []string
}

func (f *fakeDatasetService) record(ctx context.Context, req proto.Message) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.requests, f.auth = append(f.requests, req), md.Get("authorization")
}

// SearchDatasets returns one dataset per page, so a search must follow page tokens.
func (f *fakeDatasetService) SearchDatasets(ctx context.Context, req *datasetsv1.SearchDatasetsRequest) (*datasetsv1.SearchDatasetsResponse, error) {
	f.record(ctx, req)
	if f.cancel != nil && len(f.requests) == 2 {
		f.cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if f.err != nil && len(f.requests) > f.failAfter {
		return nil, f.err
	}
	i, _ := strconv.Atoi(req.GetPageToken())
	resp := &datasetsv1.SearchDatasetsResponse{}
	if i < len(f.datasets) {
		resp.Datasets = f.datasets[i : i+1]
	}
	if i+1 < len(f.datasets) || f.endless {
		resp.NextPageToken = strconv.Itoa(i + 1)
	}
	return resp, nil
}

func (f *fakeDatasetService) BatchGetDatasets(ctx context.Context, req *datasetsv1.BatchGetDatasetsRequest) (*datasetsv1.BatchGetDatasetsResponse, error) {
	f.record(ctx, req)
	return &datasetsv1.BatchGetDatasetsResponse{Datasets: f.datasets}, f.err
}

func withDatasetService(t *testing.T, ds *Datasource, service *fakeDatasetService) *Datasource {
	t.Helper()
	conn := newInMemoryConn(t, func(s *grpc.Server) { datasetsv1.RegisterDatasetServiceServer(s, service) })
	ds.datasetService = datasetsv1.NewDatasetServiceClient(conn)
	return ds
}

// Only absolute bounds with both ends become startMs and endMs.
var (
	testDatasets = []*datasetsv1.Dataset{
		{Rid: "ri.catalog.main.dataset.a", Name: "Absolute", Bounds: &datasetsv1.DataBounds{
			Start:    &timestamppb.Timestamp{Seconds: 1700000000, Nanos: 250000000},
			End:      &timestamppb.Timestamp{Seconds: 1700000100},
			TimeBase: datasetsv1.TimeBase_TIME_BASE_ABSOLUTE,
		}},
		{Rid: "ri.catalog.main.dataset.b", Name: "Relative", Bounds: &datasetsv1.DataBounds{
			Start:    &timestamppb.Timestamp{Seconds: 5},
			End:      &timestamppb.Timestamp{Seconds: 6},
			TimeBase: datasetsv1.TimeBase_TIME_BASE_RELATIVE,
		}},
		{Rid: "ri.catalog.main.dataset.c", Name: "No end", Bounds: &datasetsv1.DataBounds{
			Start:    &timestamppb.Timestamp{Seconds: 1700000000},
			TimeBase: datasetsv1.TimeBase_TIME_BASE_ABSOLUTE,
		}},
	}
	testDatasetsJSON = `[{"rid":"ri.catalog.main.dataset.a","name":"Absolute","startMs":1700000000250,"endMs":1700000100000},` +
		`{"rid":"ri.catalog.main.dataset.b","name":"Relative"},{"rid":"ri.catalog.main.dataset.c","name":"No end"}]`
)

func TestHandleDatasetsSearch(t *testing.T) {
	notArchived := &datasetsv1.DatasetQuery{Query: &datasetsv1.DatasetQuery_IsArchived{IsArchived: false}}
	text := &datasetsv1.DatasetQuery{Query: &datasetsv1.DatasetQuery_SearchText{SearchText: "abc"}}
	inWorkspace := &datasetsv1.DatasetQuery{Query: &datasetsv1.DatasetQuery_WorkspaceRid{WorkspaceRid: testWorkspaceRid}}
	sent := func(pageSize int32, queries ...*datasetsv1.DatasetQuery) *datasetsv1.SearchDatasetsRequest {
		return &datasetsv1.SearchDatasetsRequest{
			Query:    &datasetsv1.DatasetQuery{Query: &datasetsv1.DatasetQuery_And{And: &datasetsv1.DatasetQueryList{Queries: queries}}},
			PageSize: new(pageSize),
			Sort:     &datasetsv1.DatasetSort{Field: datasetsv1.DatasetSortField_DATASET_SORT_FIELD_LAST_INGESTED_AT, Descending: true},
		}
	}

	tests := []struct {
		name, workspace, request string
		wantSent                 *datasetsv1.SearchDatasetsRequest
	}{
		{"defaults, no workspace", "", `{"searchText":" abc "}`, sent(50, notArchived, text)},
		{"workspace and explicit size", testWorkspaceRid, `{"searchText":"abc","maxResults":200}`, sent(200, notArchived, text, inWorkspace)},
		{"page size capped, empty text omits searchText", "", `{"maxResults":5000}`, sent(250, notArchived)},
		{"blank text omits searchText", "", `{"searchText":"  "}`, sent(50, notArchived)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := &fakeDatasetService{datasets: testDatasets}
			ds := withDatasetService(t, newWorkspaceTestDatasource(t, "", tt.workspace, nil), service)
			resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "datasets", Method: http.MethodPost, Body: []byte(tt.request)})
			if resp.Status != http.StatusOK {
				t.Fatalf("status = %d; body = %s", resp.Status, resp.Body)
			}
			if !proto.Equal(service.requests[0], tt.wantSent) {
				t.Errorf("sent %v, want %v", service.requests[0], tt.wantSent)
			}
			if want := `{"datasets":` + testDatasetsJSON + `,"truncated":false,"partial":false}`; string(resp.Body) != want {
				t.Errorf("response = %s, want %s", resp.Body, want)
			}
		})
	}
}

func TestHandleDatasetsByRid(t *testing.T) {
	service := &fakeDatasetService{datasets: testDatasets}
	ds := withDatasetService(t, newTestDatasource("", &mockAuthService{}, &mockDatasourceService{}), service)
	rids := []string{"ri.catalog.main.dataset.a", "ri.catalog.main.dataset.missing", "ri.catalog.main.dataset.b", "ri.catalog.main.dataset.c"}
	resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "datasets-by-rid", Method: http.MethodPost,
		Body: []byte(`{"rids":["` + rids[0] + `","` + rids[1] + `","` + rids[2] + `","` + rids[3] + `"]}`)})
	if resp.Status != http.StatusOK {
		t.Fatalf("status = %d; body = %s", resp.Status, resp.Body)
	}
	if want := (&datasetsv1.BatchGetDatasetsRequest{DatasetRids: rids}); len(service.requests) != 1 || !proto.Equal(service.requests[0], want) {
		t.Errorf("sent %v, want only %v", service.requests, want)
	}
	if !slices.Equal(service.auth, []string{"Bearer test-api-key"}) {
		t.Errorf("authorization = %q, want the API key", service.auth)
	}
	if string(resp.Body) != testDatasetsJSON {
		t.Errorf("response = %s, want %s", resp.Body, testDatasetsJSON)
	}
}

func TestHandleDatasetsPaging(t *testing.T) {
	for _, tc := range []struct {
		name, request string
		service       fakeDatasetService
		wantPages     int
		wantItems     int
		wantTruncated bool
		wantPartial   bool
	}{
		{"follows tokens to the last page", `{}`, fakeDatasetService{}, 3, 3, false, false},
		{"stops at maxResults", `{"maxResults":2}`, fakeDatasetService{}, 2, 2, true, false},
		{"stops after a fixed number of pages", `{}`, fakeDatasetService{endless: true}, maxDatasetSearchPages, 3, true, false},
		{"a later page error keeps the earlier pages", `{}`, fakeDatasetService{err: status.Error(codes.Unavailable, "down"), failAfter: 1}, 2, 1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := &tc.service
			service.datasets = testDatasets
			ds := withDatasetService(t, newTestDatasource("", &mockAuthService{}, &mockDatasourceService{}), service)
			resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "datasets", Method: http.MethodPost, Body: []byte(tc.request)})
			if len(service.requests) != tc.wantPages {
				t.Errorf("requested %d pages, want %d", len(service.requests), tc.wantPages)
			}
			var body datasetSearchResponse
			if err := json.Unmarshal(resp.Body, &body); err != nil || resp.Status != http.StatusOK || len(body.Datasets) != tc.wantItems || body.Truncated != tc.wantTruncated || body.Partial != tc.wantPartial {
				t.Errorf("status %d response = %s, want %d datasets, truncated %v, partial %v", resp.Status, resp.Body, tc.wantItems, tc.wantTruncated, tc.wantPartial)
			}
		})
	}
}

func TestHandleDatasetsCancelledAfterAPageReturnsNoPartialResults(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	service := &fakeDatasetService{datasets: testDatasets, cancel: cancel}
	ds := withDatasetService(t, newTestDatasource("", &mockAuthService{}, &mockDatasourceService{}), service)
	var got int
	err := ds.CallResource(ctx, &backend.CallResourceRequest{Path: "datasets", Method: http.MethodPost, Body: []byte(`{}`)},
		backend.CallResourceResponseSenderFunc(func(resp *backend.CallResourceResponse) error { got = resp.Status; return nil }))
	if err != nil || got == http.StatusOK {
		t.Errorf("CallResource error = %v, status = %d; want an error response", err, got)
	}
}

func TestHandleDatasetsErrors(t *testing.T) {
	for _, tc := range []struct {
		name     string
		service  *fakeDatasetService
		want     int
		wantBody string
	}{
		{"unauthenticated", &fakeDatasetService{err: status.Error(codes.Unauthenticated, "bad key")}, http.StatusUnauthorized, ""},
		{"unavailable", &fakeDatasetService{err: status.Error(codes.Unavailable, "down")}, http.StatusBadGateway, ""},
		{"rejected", &fakeDatasetService{err: status.Error(codes.InvalidArgument, "bad workspace")}, http.StatusBadRequest, "Check the data source configuration"},
		{"no gRPC connection", nil, http.StatusBadRequest, "https Nominal API base URL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := newTestDatasource("", &mockAuthService{}, &mockDatasourceService{})
			if tc.service != nil {
				ds = withDatasetService(t, ds, tc.service)
			}
			for _, req := range []*backend.CallResourceRequest{
				{Path: "datasets", Method: http.MethodPost, Body: []byte(`{}`)},
				{Path: "datasets-by-rid", Method: http.MethodPost, Body: []byte(`{"rids":["ri.catalog.main.dataset.a"]}`)},
			} {
				if resp := callResourceAndCapture(t, ds, req); resp.Status != tc.want || !strings.Contains(string(resp.Body), tc.wantBody) {
					t.Errorf("%s status = %d, want %d with %q; body = %s", req.Path, resp.Status, tc.want, tc.wantBody, resp.Body)
				}
			}
		})
	}
}

// cancelingDatasetService cancels the caller's request mid-search, as Grafana does when a newer
// dropdown search replaces it.
type cancelingDatasetService struct {
	datasetsv1.UnimplementedDatasetServiceServer
	cancel context.CancelFunc
}

func (c cancelingDatasetService) SearchDatasets(ctx context.Context, _ *datasetsv1.SearchDatasetsRequest) (*datasetsv1.SearchDatasetsResponse, error) {
	c.cancel()
	<-ctx.Done()
	return nil, ctx.Err()
}

type errorCountingLogger struct {
	sdklog.Logger
	errors atomic.Int32
}

func (l *errorCountingLogger) Error(string, ...any) { l.errors.Add(1) }

func TestHandleDatasetsCancelledIsNotAnError(t *testing.T) {
	logger := &errorCountingLogger{Logger: sdklog.NewNullLogger()}
	previous := sdklog.DefaultLogger
	sdklog.DefaultLogger = logger
	t.Cleanup(func() { sdklog.DefaultLogger = previous })

	ctx, cancel := context.WithCancel(context.Background())
	ds := newTestDatasource("", &mockAuthService{}, &mockDatasourceService{})
	conn := newInMemoryConn(t, func(s *grpc.Server) {
		datasetsv1.RegisterDatasetServiceServer(s, cancelingDatasetService{cancel: cancel})
	})
	ds.datasetService = datasetsv1.NewDatasetServiceClient(conn)
	err := ds.CallResource(ctx, &backend.CallResourceRequest{Path: "datasets", Method: http.MethodPost, Body: []byte(`{}`)},
		backend.CallResourceResponseSenderFunc(func(*backend.CallResourceResponse) error { return nil }))
	if err != nil || logger.errors.Load() != 0 {
		t.Errorf("CallResource error = %v, error logs = %d; want neither", err, logger.errors.Load())
	}
}
