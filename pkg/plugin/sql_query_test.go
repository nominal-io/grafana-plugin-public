package plugin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/grafana/grafana-plugin-sdk-go/backend"
	sdkconfig "github.com/grafana/grafana-plugin-sdk-go/config"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/grafana/grafana-plugin-sdk-go/data/sqlutil"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/api/rids"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	workspaceapi "github.com/nominal-io/nominal-api-go/security/api/workspace"
	sqlv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/sql/v1"
	"github.com/palantir/pkg/bearertoken"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func sqlTestWorkspaceRid(t *testing.T) rids.WorkspaceRid {
	t.Helper()
	workspace, err := parseWorkspaceRid(testWorkspaceRid)
	if err != nil {
		t.Fatalf("parseWorkspaceRid() error = %v", err)
	}
	return *workspace
}

func sqlTestExecution(t *testing.T, service sqlv1.SqlServiceClient) *NominalQueryExecution {
	t.Helper()
	workspace := sqlTestWorkspaceRid(t)
	return newNominalQueryExecution(&Datasource{workspaceRid: &workspace, sqlService: service}, &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}})
}

func sqlQueryService(t *testing.T, query sqlQueryHandler) sqlv1.SqlServiceClient {
	t.Helper()
	return newFakeSQLService(t, &fakeSQLService{query: query})
}

// sqlStatusError builds an error shaped like the SQL service's: a generic status message plus an
// ErrorInfo whose metadata carries the query ID and a specific detail.
func sqlStatusError(t *testing.T, code codes.Code, message, queryID, detail string) error {
	t.Helper()
	st, err := status.New(code, message).WithDetails(&errdetails.ErrorInfo{
		Reason:   "SQL_ERROR",
		Domain:   "nominal.sql.v1",
		Metadata: map[string]string{"sqlQueryId": queryID, "detail": detail},
	})
	if err != nil {
		t.Fatalf("status.WithDetails() error = %v", err)
	}
	return st.Err()
}

// sqlPayloadServer streams payload as a single response message.
func sqlPayloadServer(payload []byte) sqlQueryHandler {
	return func(_ *sqlv1.SqlServiceQueryRequest, stream grpc.ServerStreamingServer[sqlv1.SqlServiceQueryResponse]) error {
		return stream.Send(&sqlv1.SqlServiceQueryResponse{QueryId: "q", Payload: payload})
	}
}

func sqlValueStream(t *testing.T, value float64) []byte {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Float64}}, nil)
	return sqlArrowStream(t, schema, 1, func(b *array.RecordBuilder) { b.Field(0).(*array.Float64Builder).Append(value) })
}

func executeTestSQLQuery(t *testing.T, ctx context.Context, e *NominalQueryExecution, queryJSON string) backend.DataResponse {
	t.Helper()
	// The range ends inside a millisecond, so a test can see whether a format moves the end.
	timeRange := backend.TimeRange{To: time.Date(2026, 10, 12, 10, 0, 0, 123_000_000, time.UTC)}
	prepared, response := e.prepareQuery(context.Background(), backend.DataQuery{RefID: "A", TimeRange: timeRange, JSON: []byte(queryJSON)})
	if response != nil {
		t.Fatalf("prepareQuery() error = %v", response.Error)
	}
	return e.executeSQLQuery(ctx, prepared)
}

func TestPrepareQuerySQL(t *testing.T) {
	e := newTestQueryExecution(&Datasource{}, nil)
	for _, tc := range []struct {
		name       string
		json       string
		wantFormat sqlutil.FormatQueryOption
	}{
		{name: "table", json: `{"queryType":"sql","rawSql":"SELECT 1","format":"table"}`, wantFormat: sqlutil.FormatOptionTable},
		{name: "time series", json: `{"queryType":"sql","rawSql":"SELECT 1","format":"timeseries"}`, wantFormat: sqlutil.FormatOptionTimeSeries},
		{name: "no format", json: `{"queryType":"sql","rawSql":"SELECT 1"}`, wantFormat: sqlutil.FormatOptionTimeSeries},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := backend.DataQuery{RefID: "A", Interval: time.Minute, JSON: []byte(tc.json)}
			prepared, response := e.prepareQuery(context.Background(), q)
			if response != nil {
				t.Fatalf("prepareQuery() error = %v", response.Error)
			}
			if prepared.Kind != preparedQuerySQL || prepared.SQL == nil {
				t.Fatalf("prepareQuery() = %+v, want a SQL query", prepared)
			}
			if got := *prepared.SQL; got.RawSQL != "SELECT 1" || got.Format != tc.wantFormat || got.RefID != "A" || got.Interval != time.Minute {
				t.Errorf("prepared SQL = %+v, want SELECT 1 with format %v for A", got, tc.wantFormat)
			}
		})
	}
	_, response := e.prepareQuery(context.Background(), backend.DataQuery{JSON: []byte(`{"queryType":"sql","rawSql":" "}`)})
	if response == nil || response.Error.Error() != "SQL query is empty" {
		t.Errorf("prepareQuery(blank SQL) = %v, want %q", response, "SQL query is empty")
	}
}

func TestResolveSQLWorkspace(t *testing.T) {
	t.Run("caches the default workspace", func(t *testing.T) {
		service := &mockWorkspaceService{defaultWorkspace: &workspaceapi.Workspace{Rid: sqlTestWorkspaceRid(t)}}
		ds := &Datasource{workspaceService: service, defaultSQLWorkspace: newTTLCache[string](time.Minute)}
		for range 2 {
			if got, err := ds.resolveSQLWorkspace(context.Background(), &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}}); err != nil || got != testWorkspaceRid {
				t.Fatalf("resolveSQLWorkspace() = %q, %v; want %q", got, err, testWorkspaceRid)
			}
		}
		if service.defaultCalls != 1 {
			t.Errorf("GetDefaultWorkspace calls = %d, want 1", service.defaultCalls)
		}
	})
	t.Run("prefers the configured workspace", func(t *testing.T) {
		workspace := sqlTestWorkspaceRid(t)
		service := &mockWorkspaceService{}
		ds := &Datasource{workspaceRid: &workspace, workspaceService: service}
		if got, err := ds.resolveSQLWorkspace(context.Background(), &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}}); err != nil || got != testWorkspaceRid || service.defaultCalls != 0 {
			t.Errorf("resolveSQLWorkspace() = %q, %v after %d lookups; want %q without a lookup", got, err, service.defaultCalls, testWorkspaceRid)
		}
	})
	t.Run("reports a missing default workspace", func(t *testing.T) {
		ds := &Datasource{workspaceService: &mockWorkspaceService{}, defaultSQLWorkspace: newTTLCache[string](time.Minute)}
		if _, err := ds.resolveSQLWorkspace(context.Background(), &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}}); !errors.Is(err, errNoSQLWorkspace) {
			t.Errorf("resolveSQLWorkspace() error = %v, want errNoSQLWorkspace", err)
		}
	})
	t.Run("retries after a failed lookup", func(t *testing.T) {
		service := &mockWorkspaceService{}
		service.defaultFunc = func() (*workspaceapi.Workspace, error) {
			if service.defaultCalls == 1 {
				return nil, errors.New("unavailable")
			}
			return &workspaceapi.Workspace{Rid: sqlTestWorkspaceRid(t)}, nil
		}
		ds := &Datasource{workspaceService: service, defaultSQLWorkspace: newTTLCache[string](time.Minute)}
		if _, err := ds.resolveSQLWorkspace(context.Background(), &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}}); err == nil {
			t.Fatal("resolveSQLWorkspace() error = nil on the failed lookup")
		}
		if got, err := ds.resolveSQLWorkspace(context.Background(), &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}}); err != nil || got != testWorkspaceRid {
			t.Errorf("resolveSQLWorkspace() after a failure = %q, %v; want %q", got, err, testWorkspaceRid)
		}
	})
	t.Run("shares one lookup between concurrent queries", func(t *testing.T) {
		service := &blockingWorkspaceService{release: make(chan struct{})}
		service.defaultWorkspace = &workspaceapi.Workspace{Rid: sqlTestWorkspaceRid(t)}
		ds := &Datasource{workspaceService: service, defaultSQLWorkspace: newTTLCache[string](time.Minute)}
		results := make([]string, 8)
		var wg sync.WaitGroup
		for i := range results {
			wg.Go(func() {
				results[i], _ = ds.resolveSQLWorkspace(context.Background(), &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}})
			})
		}
		time.Sleep(20 * time.Millisecond)
		close(service.release)
		wg.Wait()
		if calls := service.calls.Load(); calls != 1 || slices.ContainsFunc(results, func(rid string) bool { return rid != testWorkspaceRid }) {
			t.Errorf("GetDefaultWorkspace calls, results = %d, %v; want 1 lookup and %s for every query", calls, results, testWorkspaceRid)
		}
	})
}

// blockingWorkspaceService holds default workspace lookups until release is closed.
type blockingWorkspaceService struct {
	mockWorkspaceService
	calls   atomic.Int32
	release chan struct{}
}

func (s *blockingWorkspaceService) GetDefaultWorkspace(context.Context, bearertoken.Token) (*workspaceapi.Workspace, error) {
	s.calls.Add(1)
	<-s.release
	return s.defaultWorkspace, nil
}

func TestExecuteSQLQuery(t *testing.T) {
	var request *sqlv1.SqlServiceQueryRequest
	var authorization []string
	e := sqlTestExecution(t, sqlQueryService(t, func(req *sqlv1.SqlServiceQueryRequest, stream grpc.ServerStreamingServer[sqlv1.SqlServiceQueryResponse]) error {
		request = req
		md, _ := metadata.FromIncomingContext(stream.Context())
		authorization = md.Get("authorization")
		return sqlPayloadServer(sqlValueStream(t, 42))(req, stream)
	}))
	response := executeTestSQLQuery(t, context.Background(), e, `{"queryType":"sql","rawSql":"SELECT 42","format":"table"}`)
	if response.Error != nil || len(response.Frames) != 1 {
		t.Fatalf("executeSQLQuery() = %v, %d frames; want one frame", response.Error, len(response.Frames))
	}
	if frame := response.Frames[0]; frame.RefID != "A" || frame.Meta.ExecutedQueryString != "SELECT 42" {
		t.Errorf("frame RefID, meta = %q, %+v; want A with SELECT 42", frame.RefID, frame.Meta)
	}
	if request.GetQuery() != "SELECT 42" || request.GetWorkspaceRid() != testWorkspaceRid || request.MaxRows != nil {
		t.Errorf("request = %v, want SELECT 42 in %s without a row cap", request, testWorkspaceRid)
	}
	if want := sqlv1.SqlServiceQueryResultFormat_SQL_SERVICE_QUERY_RESULT_FORMAT_ARROW_STREAM; request.GetResultFormat() != want {
		t.Errorf("request result format = %v, want %v", request.GetResultFormat(), want)
	}
	if len(authorization) != 1 || authorization[0] != "Bearer k" {
		t.Errorf("authorization metadata = %q, want [%q]", authorization, "Bearer k")
	}
}

// sqlSeriesStream is a time series result with two series, channel a and channel b.
func sqlSeriesStream(t *testing.T) []byte {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: &arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"}},
		{Name: "channel", Type: arrow.BinaryTypes.String},
		{Name: "value", Type: arrow.PrimitiveTypes.Float64},
	}, nil)
	return sqlArrowStream(t, schema, 1, func(b *array.RecordBuilder) {
		b.Field(0).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 1}, nil)
		b.Field(1).(*array.StringBuilder).AppendValues([]string{"a", "b"}, nil)
		b.Field(2).(*array.Float64Builder).AppendValues([]float64{1, 2}, nil)
	})
}

func TestExecuteSQLQueryFormats(t *testing.T) {
	series := sqlSeriesStream(t)
	const end = "SELECT TIMESTAMP '2026-10-12 10:00:00.123'"
	for _, tc := range []struct {
		name       string
		payload    []byte
		format     string
		scroll     string
		wantFrames int
		wantVis    data.VisType
		wantSQL    string
	}{
		{name: "table", payload: series, format: "table", wantFrames: 1, wantVis: data.VisTypeTable, wantSQL: end},
		{name: "time series", payload: series, format: "timeseries", wantFrames: 2, wantVis: data.VisTypeGraph, wantSQL: end},
		{name: "logs", payload: series, format: "logs", wantFrames: 1, wantVis: data.VisTypeLogs, wantSQL: "SELECT TIMESTAMP '2026-10-12 10:00:00.124'"},
		{name: "time series format without a time column", payload: sqlValueStream(t, 42), format: "timeseries", wantFrames: 1, wantVis: data.VisTypeTable, wantSQL: end},
		{name: "logs continuing from a line", payload: series, format: "logs", scroll: `,"scrollId":"1791799200123000345:1f"`, wantFrames: 1, wantVis: data.VisTypeLogs, wantSQL: "SELECT TIMESTAMP '2026-10-12 10:00:00.123000346'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := sqlTestExecution(t, sqlQueryService(t, sqlPayloadServer(tc.payload)))
			response := executeTestSQLQuery(t, context.Background(), e, `{"queryType":"sql","rawSql":"SELECT $__timeTo()","format":"`+tc.format+`"`+tc.scroll+`}`)
			if response.Error != nil || len(response.Frames) != tc.wantFrames {
				t.Fatalf("executeSQLQuery() = %v, %d frames; want %d frames", response.Error, len(response.Frames), tc.wantFrames)
			}
			for i, frame := range response.Frames {
				if frame.RefID != "A" || frame.Meta.ExecutedQueryString != tc.wantSQL || frame.Meta.PreferredVisualization != tc.wantVis {
					t.Errorf("frame %d RefID, meta = %q, %+v; want A with %s and %s", i, frame.RefID, frame.Meta, tc.wantSQL, tc.wantVis)
				}
			}
		})
	}
}

// sqlLogLines serves lines at the given nanoseconds into 10:00:00.123 on the day executeTestSQLQuery's
// range ends, newest first, up to limit. A line's message is its index. The query's last TIMESTAMP
// literal bounds the lines: with < when the query compares with <, else inclusively.
func sqlLogLines(t *testing.T, nanos []int, limit int) sqlQueryHandler {
	base := time.Date(2026, 10, 12, 10, 0, 0, 123_000_000, time.UTC)
	return func(req *sqlv1.SqlServiceQueryRequest, stream grpc.ServerStreamingServer[sqlv1.SqlServiceQueryResponse]) error {
		_, literal, _ := strings.Cut(req.Query[strings.LastIndex(req.Query, "TIMESTAMP '"):], "'")
		bound, err := time.Parse("2006-01-02 15:04:05.999999999", strings.TrimSuffix(literal, "'"))
		if err != nil {
			t.Errorf("time.Parse() error = %v", err)
		}
		strict := strings.Contains(req.Query, "< TIMESTAMP")
		var lines []int
		for i, n := range nanos {
			if at := base.Add(time.Duration(n)); at.Before(bound) || (!strict && at.Equal(bound)) {
				lines = append(lines, i)
			}
		}
		slices.SortStableFunc(lines, func(a, b int) int { return nanos[b] - nanos[a] })
		lines = lines[:min(limit, len(lines))]
		times, messages := make([]string, len(lines)), make([]string, len(lines))
		for i, line := range lines {
			times[i], messages[i] = strconv.FormatInt(base.Add(time.Duration(nanos[line])).UnixNano(), 10), strconv.Quote(strconv.Itoa(line))
		}
		payload := logStream(t,
			testLogColumn{name: "ts", typ: &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}, values: "[" + strings.Join(times, ",") + "]"},
			strColumn("message", "["+strings.Join(messages, ",")+"]"))
		return stream.Send(&sqlv1.SqlServiceQueryResponse{QueryId: "q", Payload: payload})
	}
}

func TestExecuteSQLQueryContinuesFromTheLine(t *testing.T) {
	for _, tc := range []struct {
		name      string
		filter    string
		nanos     []int
		limit     int
		lineNanos int
		want      []string
	}{
		// The line at 2 ns ended the last page; the line at 3 ns was shown before it.
		{name: "BETWEEN with lines 1 ns apart", filter: "$__timeFilter(ts)", nanos: []int{3, 2, 1}, limit: 2, lineNanos: 2, want: []string{"1", "2"}},
		// The last page ended with one of the two lines at 3 ns.
		{name: "< keeps lines at the line's time", filter: "ts < $__timeTo()", nanos: []int{6, 3, 3, 1}, limit: 3, lineNanos: 3, want: []string{"1", "2", "3"}},
		{name: "< at the last nanosecond of the millisecond", filter: "ts < $__timeTo()", nanos: []int{999_999, 999_999, 1}, limit: 3, lineNanos: 999_999, want: []string{"0", "1", "2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := sqlTestExecution(t, sqlQueryService(t, sqlLogLines(t, tc.nanos, tc.limit)))
			lineID := time.Date(2026, 10, 12, 10, 0, 0, 123_000_000+tc.lineNanos, time.UTC).UnixNano()
			response := executeTestSQLQuery(t, context.Background(), e, fmt.Sprintf(`{"queryType":"sql","format":"logs","rawSql":"SELECT ts, message FROM logs WHERE %s","scrollId":"%d:1f"}`, tc.filter, lineID))
			if response.Error != nil || len(response.Frames) != 1 {
				t.Fatalf("executeSQLQuery() = %v, %d frames; want 1 frame", response.Error, len(response.Frames))
			}
			var got []string
			for i := range response.Frames[0].Rows() {
				body, _, _ := logRow(response.Frames[0], i)
				got = append(got, body)
			}
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("lines = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestExecuteSQLQueryAppliesGrafanaRowLimit(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	stream := sqlArrowStream(t, schema, 1, func(b *array.RecordBuilder) { b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil) })
	e := sqlTestExecution(t, sqlQueryService(t, sqlPayloadServer(stream)))
	ctx := sdkconfig.WithGrafanaConfig(context.Background(), sdkconfig.NewGrafanaCfg(map[string]string{
		sdkconfig.SQLRowLimit:                      "2",
		sdkconfig.SQLMaxOpenConnsDefault:           "100",
		sdkconfig.SQLMaxIdleConnsDefault:           "100",
		sdkconfig.SQLMaxConnLifetimeSecondsDefault: "14400",
	}))
	response := executeTestSQLQuery(t, ctx, e, `{"queryType":"sql","rawSql":"SELECT v","format":"table"}`)
	if response.Error != nil || response.Frames[0].Rows() != 2 {
		t.Fatalf("executeSQLQuery() = %v; want 2 rows", response.Error)
	}
	if meta := response.Frames[0].Meta; len(meta.Notices) != 1 || !strings.HasPrefix(meta.Notices[0].Text, "Results have been limited to 2 rows") || meta.ExecutedQueryString != "SELECT v" {
		t.Errorf("frame meta = %+v, want the row-limit notice and the executed query", meta)
	}
}

func TestExecuteSQLQueryReportsWorkspaceLookupErrors(t *testing.T) {
	for _, tc := range []struct {
		name       string
		workspaces *mockWorkspaceService
		wantStatus backend.Status
		wantMsg    string
	}{
		{name: "rejected key", workspaces: &mockWorkspaceService{err: upstreamError(http.StatusUnauthorized)}, wantStatus: backend.StatusUnauthorized, wantMsg: "failed to resolve the API key's default workspace: UNAUTHORIZED Default:Unauthorized"},
		{name: "no default workspace", workspaces: &mockWorkspaceService{}, wantStatus: backend.StatusBadRequest, wantMsg: errNoSQLWorkspace.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := &Datasource{workspaceService: tc.workspaces, defaultSQLWorkspace: newTTLCache[string](time.Minute), sqlService: sqlQueryService(t, sqlPayloadServer(sqlValueStream(t, 1)))}
			e := newNominalQueryExecution(ds, &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}})
			response := executeTestSQLQuery(t, context.Background(), e, `{"queryType":"sql","rawSql":"SELECT 1"}`)
			if response.Status != tc.wantStatus || response.ErrorSource != backend.ErrorSourceDownstream {
				t.Errorf("status, source = %v, %q; want %v, downstream", response.Status, response.ErrorSource, tc.wantStatus)
			}
			if response.Error == nil || !strings.HasPrefix(response.Error.Error(), tc.wantMsg) {
				t.Errorf("error = %v, want it to start with %q", response.Error, tc.wantMsg)
			}
		})
	}
}

func TestExecuteSQLQueryErrors(t *testing.T) {
	invalid := sqlStatusError(t, codes.InvalidArgument, "SQL query is invalid", "q-1", "bad query")
	throttled := sqlStatusError(t, codes.ResourceExhausted, "throttled", "q-2", "")
	nullTime := logStream(t, tsColumn("ts", `[null]`), strColumn("message", `["m"]`), testLogColumn{name: "v", typ: arrow.PrimitiveTypes.Float64, values: `[1]`})
	for _, tc := range []struct {
		name       string
		handler    sqlQueryHandler
		format     string
		timeout    time.Duration
		wantStatus backend.Status
		wantMsg    string
	}{
		{
			name: "rejected query",
			handler: func(*sqlv1.SqlServiceQueryRequest, grpc.ServerStreamingServer[sqlv1.SqlServiceQueryResponse]) error {
				return invalid
			},
			wantStatus: backend.StatusBadRequest,
			wantMsg:    "bad query (sqlQueryId: q-1)",
		},
		{
			name: "failure after the first batch",
			handler: func(_ *sqlv1.SqlServiceQueryRequest, stream grpc.ServerStreamingServer[sqlv1.SqlServiceQueryResponse]) error {
				payload := sqlValueStream(t, 1)
				if err := stream.Send(&sqlv1.SqlServiceQueryResponse{Payload: payload[:len(payload)-8]}); err != nil {
					return err
				}
				return throttled
			},
			wantStatus: backend.StatusTooManyRequests,
			wantMsg:    "throttled (sqlQueryId: q-2)",
		},
		{
			name: "Grafana deadline",
			handler: func(_ *sqlv1.SqlServiceQueryRequest, stream grpc.ServerStreamingServer[sqlv1.SqlServiceQueryResponse]) error {
				<-stream.Context().Done()
				return stream.Context().Err()
			},
			timeout:    50 * time.Millisecond,
			wantStatus: backend.StatusTimeout,
			wantMsg:    "SQL query timed out",
		},
		{name: "null time in a time series", handler: sqlPayloadServer(nullTime), wantStatus: backend.StatusBadRequest, wantMsg: (&nullTimeError{column: "ts"}).Error()},
		{name: "null time in logs", handler: sqlPayloadServer(nullTime), format: "logs", wantStatus: backend.StatusBadRequest, wantMsg: (&nullTimeError{column: "ts"}).Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}
			response := executeTestSQLQuery(t, ctx, sqlTestExecution(t, sqlQueryService(t, tc.handler)), `{"queryType":"sql","rawSql":"SELECT x FROM t WHERE $__timeFilter(ts)","format":"`+tc.format+`"}`)
			if response.Status != tc.wantStatus || response.ErrorSource != backend.ErrorSourceDownstream {
				t.Errorf("status, source = %v, %q; want %v, downstream", response.Status, response.ErrorSource, tc.wantStatus)
			}
			if response.Error == nil || !strings.HasPrefix(response.Error.Error(), tc.wantMsg) {
				t.Errorf("error = %v, want it to start with %q", response.Error, tc.wantMsg)
			}
			if len(response.Frames) != 1 || response.Frames[0].Meta.ExecutedQueryString == "" {
				t.Errorf("frames = %v, want one frame with the expanded SQL for the query inspector", response.Frames)
			}
		})
	}
}

func TestSQLErrorResponse(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	invalid := sqlStatusError(t, codes.InvalidArgument, "SQL query is invalid", "q-2", "Column 'x' not found")
	for _, tc := range []struct {
		name       string
		ctx        context.Context
		err        error
		wantStatus backend.Status
		wantSource backend.ErrorSource
		wantMsg    string
	}{
		{name: "cancelled by Grafana", ctx: cancelled, err: status.Error(codes.Canceled, "canceled"), wantStatus: backend.StatusInternal, wantSource: backend.ErrorSourceDownstream, wantMsg: "SQL query was cancelled"},
		{name: "rejected mid-stream", ctx: context.Background(), err: fmt.Errorf("failed to read Arrow stream: %w", invalid), wantStatus: backend.StatusBadRequest, wantSource: backend.ErrorSourceDownstream, wantMsg: "Column 'x' not found (sqlQueryId: q-2)"},
		{name: "server time limit", ctx: context.Background(), err: sqlStatusError(t, codes.DeadlineExceeded, "SQL query timed out", "q-3", ""), wantStatus: backend.StatusTimeout, wantSource: backend.ErrorSourceDownstream, wantMsg: "SQL query timed out (sqlQueryId: q-3)"},
		{name: "status without details", ctx: context.Background(), err: status.Error(codes.Unauthenticated, ""), wantStatus: backend.StatusUnauthorized, wantSource: backend.ErrorSourceDownstream, wantMsg: "SQL endpoint returned Unauthenticated"},
		{name: "no workspace", ctx: context.Background(), err: errNoSQLWorkspace, wantStatus: backend.StatusBadRequest, wantSource: backend.ErrorSourceDownstream, wantMsg: errNoSQLWorkspace.Error()},
		{name: "workspace lookup unreachable", ctx: context.Background(), err: &workspaceLookupError{errors.New("connection refused")}, wantStatus: backend.StatusBadGateway, wantSource: backend.ErrorSourceDownstream, wantMsg: "failed to resolve the API key's default workspace: connection refused"},
		{name: "plugin error", ctx: context.Background(), err: errors.New("SQL response was empty"), wantStatus: backend.StatusInternal, wantMsg: "SQL response was empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := sqlErrorResponse(tc.ctx, tc.err)
			if response.Status != tc.wantStatus || response.ErrorSource != tc.wantSource {
				t.Errorf("status, source = %v, %q; want %v, %q", response.Status, response.ErrorSource, tc.wantStatus, tc.wantSource)
			}
			if response.Error == nil || !strings.HasPrefix(response.Error.Error(), tc.wantMsg) {
				t.Errorf("error = %v, want it to start with %q", response.Error, tc.wantMsg)
			}
		})
	}
}

func TestExecuteSQLQueryReportsUnusableBaseURL(t *testing.T) {
	instance, err := NewDatasource(context.Background(), backend.DataSourceInstanceSettings{JSONData: []byte(`{"baseUrl":"http://example/api"}`)})
	if err != nil {
		t.Fatalf("NewDatasource() error = %v", err)
	}
	ds := instance.(*Datasource)
	workspace := sqlTestWorkspaceRid(t)
	ds.workspaceRid = &workspace
	e := newNominalQueryExecution(ds, &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}})
	response := executeTestSQLQuery(t, context.Background(), e, `{"queryType":"sql","rawSql":"SELECT 1"}`)
	const want = "SQL queries need an https Nominal API base URL"
	if response.Status != backend.StatusBadRequest || response.ErrorSource != backend.ErrorSourceDownstream || response.Error == nil || response.Error.Error() != want {
		t.Errorf("executeSQLQuery() = %v, %q, %v; want %v, downstream, %q", response.Status, response.ErrorSource, response.Error, backend.StatusBadRequest, want)
	}
}

func TestExecuteSQLQueryRecoversPanics(t *testing.T) {
	e := sqlTestExecution(t, sqlQueryService(t, sqlPayloadServer(nil)))
	response := e.executeSQLQuery(context.Background(), preparedQuery{Kind: preparedQuerySQL})
	if response.Status != backend.StatusInternal || response.Error == nil {
		t.Errorf("executeSQLQuery(nil query) = %v, %v; want an internal error instead of a panic", response.Status, response.Error)
	}
}

func TestQueryDataMixesSQLAndCompute(t *testing.T) {
	var calls atomic.Int32
	client := sqlQueryService(t, func(req *sqlv1.SqlServiceQueryRequest, s grpc.ServerStreamingServer[sqlv1.SqlServiceQueryResponse]) error {
		calls.Add(1)
		return sqlPayloadServer(sqlValueStream(t, 42))(req, s)
	})
	workspace := sqlTestWorkspaceRid(t)
	compute := &mockComputeService{batchComputeResponse: computeapi.BatchComputeWithUnitsResponse{
		Results: []computeapi.ComputeWithUnitsResult{createMockArrowComputeResult([]float64{7})},
	}}
	ds := withCatalog(&Datasource{workspaceRid: &workspace, sqlService: client, computeService: compute})
	req := newQueryRequest([]backend.DataQuery{
		{RefID: "SQL", JSON: []byte(`{"queryType":"sql","rawSql":"SELECT 42","format":"table"}`)},
		{RefID: "Compute", JSON: []byte(`{"queryType":"compute","assetRid":"ri.nominal.main.asset.1","channel":"temp","dataScopeName":"default","buckets":100}`), TimeRange: backend.TimeRange{From: time.Unix(0, 0), To: time.Unix(3600, 0)}},
		{RefID: "InvalidSQL", JSON: []byte(`{"queryType":"sql","rawSql":" "}`)},
	})
	response, err := ds.QueryData(context.Background(), req)
	if err != nil {
		t.Fatalf("QueryData() error = %v", err)
	}
	for ref, want := range map[string]float64{"SQL": 42, "Compute": 7} {
		result := response.Responses[ref]
		if result.Error != nil || len(result.Frames) != 1 || result.Frames[0].Rows() != 1 {
			t.Fatalf("response %s = %+v, want one frame with one row", ref, result)
		}
		fields := result.Frames[0].Fields
		if got, err := fields[len(fields)-1].FloatAt(0); err != nil || got != want {
			t.Errorf("response %s value = %v, %v; want %v", ref, got, err, want)
		}
	}
	if response.Responses["InvalidSQL"].Error == nil {
		t.Error("response InvalidSQL has no error, want the empty-SQL error")
	}
	if calls.Load() != 1 || compute.batchComputeCalls != 1 || len(compute.lastBatchRequest.Requests) != 1 {
		t.Errorf("SQL calls, Compute calls, Compute requests = %d, %d, %d; want 1, 1, 1", calls.Load(), compute.batchComputeCalls, len(compute.lastBatchRequest.Requests))
	}
}

func TestSQLQueriesRunInParallelWithinTheLimit(t *testing.T) {
	var active, peak, total atomic.Int32
	stream := sqlValueStream(t, 1)
	client := sqlQueryService(t, func(req *sqlv1.SqlServiceQueryRequest, s grpc.ServerStreamingServer[sqlv1.SqlServiceQueryResponse]) error {
		current := active.Add(1)
		defer active.Add(-1)
		total.Add(1)
		for old := peak.Load(); current > old && !peak.CompareAndSwap(old, current); old = peak.Load() {
		}
		time.Sleep(10 * time.Millisecond)
		return sqlPayloadServer(stream)(req, s)
	})
	queries := make([]backend.DataQuery, 20)
	for i := range queries {
		queries[i] = backend.DataQuery{RefID: strconv.Itoa(i), JSON: []byte(`{"queryType":"sql","rawSql":"SELECT 1","format":"table"}`)}
	}
	response := sqlTestExecution(t, client).Execute(context.Background(), queries)
	if got := peak.Load(); got < 2 || got > maxConcurrentRequests {
		t.Errorf("peak concurrent SQL queries = %d, want between 2 and %d", got, maxConcurrentRequests)
	}
	if total.Load() != 20 || len(response.Responses) != 20 {
		t.Errorf("SQL calls, responses = %d, %d; want 20, 20", total.Load(), len(response.Responses))
	}
	for ref, res := range response.Responses {
		if res.Error != nil {
			t.Errorf("response %s error = %v", ref, res.Error)
		}
	}
}

func TestExecuteNamesSQLSeriesByQueryWhenThereAreSeveral(t *testing.T) {
	unlabeledSchema := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: &arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"}},
		{Name: "value", Type: arrow.PrimitiveTypes.Float64},
	}, nil)
	unlabeled := sqlArrowStream(t, unlabeledSchema, 1, func(b *array.RecordBuilder) {
		b.Field(0).(*array.TimestampBuilder).Append(1)
		b.Field(1).(*array.Float64Builder).Append(1)
	})
	payloads := map[string][]byte{
		"SELECT labeled":   sqlSeriesStream(t),
		"SELECT unlabeled": unlabeled,
		"SELECT empty":     sqlArrowStream(t, unlabeledSchema, 1, func(*array.RecordBuilder) {}),
	}
	client := sqlQueryService(t, func(req *sqlv1.SqlServiceQueryRequest, stream grpc.ServerStreamingServer[sqlv1.SqlServiceQueryResponse]) error {
		return sqlPayloadServer(payloads[req.GetQuery()])(req, stream)
	})
	query := func(refID, sql string) backend.DataQuery {
		return backend.DataQuery{RefID: refID, JSON: []byte(`{"queryType":"sql","rawSql":"` + sql + `"}`)}
	}
	for _, tc := range []struct {
		name    string
		queries []backend.DataQuery
		want    map[string][]string // each frame's display name by refID, "" when Grafana names it
	}{
		{"one query", []backend.DataQuery{query("A", "SELECT labeled")}, map[string][]string{"A": {"a", "b"}}},
		{"two queries", []backend.DataQuery{query("A", "SELECT labeled"), query("B", "SELECT unlabeled")}, map[string][]string{"A": {"A a", "A b"}, "B": {""}}},
		// Grafana leaves out query B's empty frame, so it would not add letters either.
		{"two queries, one with no rows", []backend.DataQuery{query("A", "SELECT labeled"), query("B", "SELECT empty")}, map[string][]string{"A": {"a", "b"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := sqlTestExecution(t, client).Execute(context.Background(), tc.queries)
			for refID, want := range tc.want {
				var got []string
				for _, frame := range response.Responses[refID].Frames {
					var name string
					if config := frame.Fields[1].Config; config != nil {
						name = config.DisplayNameFromDS
					}
					got = append(got, name)
				}
				if !slices.Equal(got, want) {
					t.Errorf("response %s display names = %q, want %q", refID, got, want)
				}
			}
		})
	}
}

func TestCheckSQLReportsServiceErrors(t *testing.T) {
	denied := sqlStatusError(t, codes.PermissionDenied, "SQL is not enabled for this key", "", "")
	client := newFakeSQLService(t, &fakeSQLService{catalog: func(context.Context) error { return denied }})
	workspace := sqlTestWorkspaceRid(t)
	ds := &Datasource{workspaceRid: &workspace, sqlService: client}
	if err := ds.checkSQL(context.Background(), &models.PluginSettings{Secrets: &models.SecretPluginSettings{AuthToken: "k"}}); err == nil || err.Error() != "SQL is not enabled for this key" {
		t.Errorf("checkSQL() error = %v, want the SQL service's error", err)
	}
}
