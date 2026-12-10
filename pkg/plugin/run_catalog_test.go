package plugin

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	runv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/run/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	testRunA       = "ri.scout.main.run.a"
	testRunB       = "ri.scout.main.run.b"
	testRunMissing = "ri.scout.main.run.missing"
	testAssetA     = "ri.scout.main.asset.a"
)

// fakeRunService serves runs by RID, answers NOT_FOUND for any other RID, and records requests.
// GetRuns fails the whole batch when any run is missing, or with UNAVAILABLE when batchesDown is set.
type fakeRunService struct {
	runv1.UnimplementedRunServiceServer
	runs         map[string]*runv1.Run
	batchesDown  bool
	getCalls     atomic.Int32
	getRunsCalls atomic.Int32
	// mu guards search and auth, which handlers write while the test reads them.
	mu     sync.Mutex
	search *runv1.SearchRunsRequest
	auth   []string
}

func (f *fakeRunService) recordAuth(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	f.auth = md.Get("authorization")
	f.mu.Unlock()
}

func (f *fakeRunService) GetRun(ctx context.Context, req *runv1.GetRunRequest) (*runv1.GetRunResponse, error) {
	f.getCalls.Add(1)
	f.recordAuth(ctx)
	run, ok := f.runs[req.GetRid()]
	if !ok {
		return nil, status.Error(codes.NotFound, "no such run")
	}
	return &runv1.GetRunResponse{Run: run}, nil
}

func (f *fakeRunService) GetRuns(ctx context.Context, req *runv1.GetRunsRequest) (*runv1.GetRunsResponse, error) {
	f.getRunsCalls.Add(1)
	f.recordAuth(ctx)
	if f.batchesDown {
		return nil, status.Error(codes.Unavailable, "down")
	}
	runs := map[string]*runv1.Run{}
	for _, rid := range req.GetRids() {
		if runs[rid] = f.runs[rid]; runs[rid] == nil {
			return nil, status.Error(codes.NotFound, "no such run")
		}
	}
	return &runv1.GetRunsResponse{Runs: runs}, nil
}

func (f *fakeRunService) SearchRuns(_ context.Context, req *runv1.SearchRunsRequest) (*runv1.SearchRunsResponse, error) {
	f.mu.Lock()
	f.search = req
	f.mu.Unlock()
	return &runv1.SearchRunsResponse{Results: []*runv1.Run{f.runs[testRunA], f.runs[testRunB]}}, nil
}

func withRunService(t *testing.T, ds *Datasource, service *fakeRunService) *Datasource {
	t.Helper()
	conn := newInMemoryConn(t, func(s *grpc.Server) { runv1.RegisterRunServiceServer(s, service) })
	ds.runService = runv1.NewRunServiceClient(conn)
	ds.runCache = newTTLCache[*runItem](runCacheTTL)
	return ds
}

func newFakeRunService() *fakeRunService {
	return &fakeRunService{runs: map[string]*runv1.Run{
		testRunA: {
			Rid: testRunA, Title: "Closed", RunNumber: 7, Assets: []string{testAssetA},
			StartTime: &runv1.UtcTimestamp{SecondsSinceEpoch: 1700000000, OffsetNanoseconds: new(int64(250_000_000))},
			EndTime:   &runv1.UtcTimestamp{SecondsSinceEpoch: 1700000100},
		},
		testRunB: {Rid: testRunB, Title: "Open", RunNumber: 8, StartTime: &runv1.UtcTimestamp{SecondsSinceEpoch: 1700000200}},
	}}
}

const (
	testRunAJSON = `{"rid":"` + testRunA + `","title":"Closed","runNumber":7,"startMs":1700000000250,"endMs":1700000100000,` +
		`"assetRids":["` + testAssetA + `"]}`
	testRunBJSON = `{"rid":"` + testRunB + `","title":"Open","runNumber":8,"startMs":1700000200000,"assetRids":[]}`
)

func postRoute(t *testing.T, ds *Datasource, path, body string) *backend.CallResourceResponse {
	t.Helper()
	return callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: path, Method: http.MethodPost, Body: []byte(body)})
}

func TestHandleRunsSearch(t *testing.T) {
	assets := &runv1.SearchQuery{Query: &runv1.SearchQuery_Assets{Assets: &runv1.AssetsFilter{Assets: []string{testAssetA}}}}
	text := &runv1.SearchQuery{Query: &runv1.SearchQuery_SearchText{SearchText: "abc"}}
	inWorkspace := &runv1.SearchQuery{Query: &runv1.SearchQuery_Workspace{Workspace: testWorkspaceRid}}
	sent := func(queries ...*runv1.SearchQuery) *runv1.SearchRunsRequest {
		return &runv1.SearchRunsRequest{
			Sort:     &runv1.SortOptions{IsDescending: true, SortKey: &runv1.SortKey{SortKey: &runv1.SortKey_Field{Field: runv1.SortField_START_TIME}}},
			PageSize: 500,
			Query:    &runv1.SearchQuery{Query: &runv1.SearchQuery_AllOf{AllOf: &runv1.SearchQueryList{Queries: queries}}},
		}
	}

	tests := []struct {
		name, workspace, request string
		wantSent                 *runv1.SearchRunsRequest
	}{
		{"no filters", "", `{}`, sent()},
		{"assets, trimmed text and workspace", testWorkspaceRid, `{"assetRids":["` + testAssetA + `"],"searchText":" abc "}`, sent(assets, text, inWorkspace)},
		{"blank text is omitted", "", `{"searchText":"  "}`, sent()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := newFakeRunService()
			ds := withRunService(t, newWorkspaceTestDatasource(t, "", tt.workspace, nil), service)
			resp := postRoute(t, ds, "runs", tt.request)
			if resp.Status != http.StatusOK {
				t.Fatalf("status = %d; body = %s", resp.Status, resp.Body)
			}
			if !proto.Equal(service.search, tt.wantSent) {
				t.Errorf("sent %v, want %v", service.search, tt.wantSent)
			}
			if want := `[` + testRunAJSON + `,` + testRunBJSON + `]`; string(resp.Body) != want {
				t.Errorf("response = %s, want %s", resp.Body, want)
			}
		})
	}
}

func TestRunsFoundBySearchNeedNoGetRun(t *testing.T) {
	service := newFakeRunService()
	ds := withRunService(t, newTestDatasource("", &mockAuthService{}, &mockDatasourceService{}), service)
	postRoute(t, ds, "runs", `{}`)
	resp := postRoute(t, ds, "runs-by-rid", `{"rids":["`+testRunA+`"]}`)
	if want := `[` + testRunAJSON + `]`; string(resp.Body) != want {
		t.Errorf("response = %s, want %s", resp.Body, want)
	}
	if got := service.getCalls.Load() + service.getRunsCalls.Load(); got != 0 {
		t.Errorf("%d lookups for a run the search returned", got)
	}
}

func TestHandleRunsByRid(t *testing.T) {
	tests := []struct {
		name string
		rids []string
		want string
	}{
		{"all found", []string{testRunB, testRunA}, `[` + testRunBJSON + `,` + testRunAJSON + `]`},
		{"a missing run is left out", []string{testRunB, testRunMissing, testRunA}, `[` + testRunBJSON + `,` + testRunAJSON + `]`},
		{"one run", []string{testRunA}, `[` + testRunAJSON + `]`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := newFakeRunService()
			ds := withRunService(t, newTestDatasource("", &mockAuthService{}, &mockDatasourceService{}), service)
			resp := postRoute(t, ds, "runs-by-rid", `{"rids":["`+strings.Join(tt.rids, `","`)+`"]}`)
			if resp.Status != http.StatusOK {
				t.Fatalf("status = %d; body = %s", resp.Status, resp.Body)
			}
			if string(resp.Body) != tt.want {
				t.Errorf("response = %s, want the runs that exist, in request order: %s", resp.Body, tt.want)
			}
			if !slices.Equal(service.auth, []string{"Bearer test-api-key"}) {
				t.Errorf("authorization = %q, want the API key", service.auth)
			}
		})
	}
}

func TestRunsByRidBatches(t *testing.T) {
	apiKey := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "key"}}
	numbered := func(from, to int) []string {
		rids := make([]string, 0, to-from)
		for i := from; i < to; i++ {
			rids = append(rids, fmt.Sprintf("ri.scout.main.run.r%d", i))
		}
		return rids
	}
	tests := []struct {
		name                    string
		rids                    []string
		batchesDown             bool
		want                    []string
		wantGetRuns, wantGetRun int32
	}{
		{"one call per batch", numbered(0, 45), false, numbered(0, 45), 3, 0},
		{"duplicates are looked up once", append(numbered(0, 20), numbered(0, 20)...), false, append(numbered(0, 20), numbered(0, 20)...), 1, 0},
		{"a missing run fails only its batch", slices.Concat(numbered(0, 25), []string{testRunMissing}, numbered(25, 30)), false, numbered(0, 30), 2, 11},
		{"a failed batch falls back to single lookups", numbered(0, 3), true, numbered(0, 3), 1, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service := &fakeRunService{runs: map[string]*runv1.Run{}, batchesDown: tt.batchesDown}
			for _, rid := range numbered(0, 45) {
				service.runs[rid] = &runv1.Run{Rid: rid}
			}
			ds := withRunService(t, &Datasource{}, service)
			for range 2 {
				items, err := ds.runsByRid(context.Background(), apiKey, ridsRequest{tt.rids})
				if err != nil {
					t.Fatal(err)
				}
				got := make([]string, 0, len(items))
				for _, item := range items {
					got = append(got, item.Rid)
				}
				if !slices.Equal(got, tt.want) {
					t.Errorf("runs = %v, want %v", got, tt.want)
				}
			}
			if got, want := [2]int32{service.getRunsCalls.Load(), service.getCalls.Load()}, [2]int32{tt.wantGetRuns, tt.wantGetRun}; got != want {
				t.Errorf("GetRuns and GetRun calls over two requests = %v, want %v", got, want)
			}
		})
	}
}

func TestGRPCRoutesRejectMalformedBodies(t *testing.T) {
	datasets, runs := &fakeDatasetService{}, newFakeRunService()
	ds := withDatasetService(t, withRunService(t, newTestDatasource("", &mockAuthService{}, &mockDatasourceService{}), runs), datasets)
	manyRuns := strings.Join(slices.Repeat([]string{testRunA}, maxRunRids+1), `","`)
	for _, tc := range []struct{ name, path, body string }{
		{"datasets-by-rid with malformed rid", "datasets-by-rid", `{"rids":["ri.catalog.main.dataset.a","not a rid"]}`},
		{"datasets-by-rid with empty rids", "datasets-by-rid", `{"rids":[]}`},
		{"datasets-by-rid without rids", "datasets-by-rid", `{}`},
		{"datasets-by-rid with an asset rid", "datasets-by-rid", `{"rids":["` + testAssetA + `"]}`},
		{"runs with malformed asset rid", "runs", `{"assetRids":["not-a-rid"]}`},
		{"runs with a run rid as asset rid", "runs", `{"assetRids":["` + testRunA + `"]}`},
		{"runs-by-rid with malformed rid", "runs-by-rid", `{"rids":["` + testRunA + `","not-a-rid"]}`},
		{"runs-by-rid with an asset rid", "runs-by-rid", `{"rids":["` + testAssetA + `"]}`},
		{"runs-by-rid with empty rids", "runs-by-rid", `{"rids":[]}`},
		{"runs-by-rid with too many rids", "runs-by-rid", `{"rids":["` + manyRuns + `"]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if resp := postRoute(t, ds, tc.path, tc.body); resp.Status != http.StatusBadRequest {
				t.Errorf("status = %d, want 400; body = %s", resp.Status, resp.Body)
			}
		})
	}
	runs.mu.Lock()
	defer runs.mu.Unlock()
	if len(datasets.requests) != 0 || runs.getCalls.Load() != 0 || runs.getRunsCalls.Load() != 0 || runs.search != nil {
		t.Errorf("the services received calls for rejected bodies: %d dataset, %d GetRun, %d GetRuns, search %v",
			len(datasets.requests), runs.getCalls.Load(), runs.getRunsCalls.Load(), runs.search)
	}
}

func TestFetchRunCaching(t *testing.T) {
	apiKey := &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "key"}}
	oauth := func(user string) *models.PluginSettings {
		return &models.PluginSettings{AuthMode: "oauth", Secrets: &models.SecretPluginSettings{AuthToken: nominalToken(user, 1)}}
	}

	t.Run("a missing run is cached as nil", func(t *testing.T) {
		service := newFakeRunService()
		ds := withRunService(t, &Datasource{}, service)
		for range 2 {
			if run, err := ds.fetchRun(context.Background(), apiKey, testRunMissing); run != nil || err != nil {
				t.Fatalf("fetchRun = %v, %v; want nil, nil", run, err)
			}
		}
		if got := service.getCalls.Load(); got != 1 {
			t.Errorf("GetRun called %d times, want 1", got)
		}
	})

	t.Run("OAuth users do not share entries", func(t *testing.T) {
		service := newFakeRunService()
		ds := withRunService(t, &Datasource{}, service)
		for _, user := range []string{"alice", "bob", "alice"} {
			if run, err := ds.fetchRun(oauthTestContext(user), oauth(user), testRunA); run == nil || err != nil {
				t.Fatalf("fetchRun for %s = %v, %v", user, run, err)
			}
		}
		if got := service.getCalls.Load(); got != 2 {
			t.Errorf("GetRun called %d times, want 2 (one per user)", got)
		}
	})

	t.Run("other errors are returned", func(t *testing.T) {
		ds := &Datasource{runService: failingRunService{}, runCache: newTTLCache[*runItem](runCacheTTL)}
		if _, err := ds.fetchRun(context.Background(), apiKey, testRunA); status.Code(err) != codes.Unavailable {
			t.Errorf("err = %v, want Unavailable", err)
		}
	})
}

func TestRunsByRidBoundsCallsInFlight(t *testing.T) {
	for _, n := range []int{runBatchSize, maxRunRids} {
		t.Run(fmt.Sprint(n, " runs"), func(t *testing.T) {
			service := &refusingRunService{}
			ds := &Datasource{runService: service, runCache: newTTLCache[*runItem](runCacheTTL)}
			rids := make([]string, n)
			for i := range rids {
				rids[i] = fmt.Sprintf("ri.scout.main.run.missing-%d", i)
			}
			items, err := ds.runsByRid(context.Background(), &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "key"}}, ridsRequest{rids})
			if err != nil || len(items) != 0 {
				t.Fatalf("runsByRid = %v, %v; want no runs", items, err)
			}
			// Even one failed batch has its runs looked up concurrently.
			if got := service.peak.Load(); got < 2 || got > runLookupConcurrency {
				t.Errorf("%d lookups in flight at once, want 2 to %d", got, runLookupConcurrency)
			}
		})
	}
}

// refusingRunService refuses every GetRuns and GetRun call after a short wait and records the most
// calls in flight at once.
type refusingRunService struct {
	runv1.RunServiceClient
	inFlight, peak atomic.Int32
}

func (s *refusingRunService) GetRuns(context.Context, *runv1.GetRunsRequest, ...grpc.CallOption) (*runv1.GetRunsResponse, error) {
	s.refuse()
	return nil, status.Error(codes.NotFound, "no such run")
}

func (s *refusingRunService) GetRun(context.Context, *runv1.GetRunRequest, ...grpc.CallOption) (*runv1.GetRunResponse, error) {
	s.refuse()
	return nil, status.Error(codes.NotFound, "no such run")
}

func (s *refusingRunService) refuse() {
	n := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	for p := s.peak.Load(); n > p && !s.peak.CompareAndSwap(p, n); {
		p = s.peak.Load()
	}
	time.Sleep(time.Millisecond)
}

type failingRunService struct{ runv1.RunServiceClient }

func (failingRunService) GetRun(context.Context, *runv1.GetRunRequest, ...grpc.CallOption) (*runv1.GetRunResponse, error) {
	return nil, status.Error(codes.Unavailable, "down")
}
