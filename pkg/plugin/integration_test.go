package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/api/rids"
	nominalapi "github.com/nominal-io/nominal-api-go/io/nominal/api"
	nominaldatasource "github.com/nominal-io/nominal-api-go/io/nominal/datasource"
	eventapi "github.com/nominal-io/nominal-api-go/io/nominal/event"
	scoutapi "github.com/nominal-io/nominal-api-go/scout/api"
	assetapi "github.com/nominal-io/nominal-api-go/scout/asset/api"
	assetservice "github.com/nominal-io/nominal-api-go/scout/assets"
	ridsapi "github.com/nominal-io/nominal-api-go/scout/rids/api"
	runapi "github.com/nominal-io/nominal-api-go/scout/run/api"
	writerapi "github.com/nominal-io/nominal-api-go/storage/writer/api"
	runv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/run/v1"
	conjurehttpclient "github.com/palantir/conjure-go-runtime/v2/conjure-go-client/httpclient"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/rid"
	"github.com/palantir/pkg/safelong"
)

const liveNominalTestEnv = "NOMINAL_LIVE_TESTS"
const liveNominalDataScopeName = "primary"

// liveNominalSecondaryScope is a second data scope on the live asset. Its dataset swaps the
// temperature and humidity headers of liveNominalCSV, so its temperature channel holds humidity.
const liveNominalSecondaryScope = "secondary"
const liveNominalChannelName = "temperature"
const liveNominalLogChannel = "grafana-live-logs"

var liveNominalLogBase = time.Date(2024, 9, 5, 18, 0, 0, 0, time.UTC)

// liveNominalLogLines are the log lines the live tests write, oldest first. The first two fall inside
// the same millisecond, both after its start.
var liveNominalLogLines = []struct {
	offset              time.Duration
	message, host, rack string
}{
	{200 * time.Microsecond, "first", "h1", ""},
	{500 * time.Microsecond, "second", "h2", ""},
	{time.Second, "third", "h1", "r1"},
}

// liveNominalLogHost returns the host the line with this message was written with.
func liveNominalLogHost(message string) string {
	for _, line := range liveNominalLogLines {
		if line.message == message {
			return line.host
		}
	}
	return ""
}

const liveNominalCSV = `timestamp,relative_minutes,temperature,humidity,state
2024-09-05T18:00:00Z,0,20,50,idle
2024-09-05T18:01:00Z,1,21,49,idle
2024-09-05T18:02:00Z,2,22,48,idle
2024-09-05T18:03:00Z,3,23,47,idle
2024-09-05T18:04:00Z,4,24,46,idle
2024-09-05T18:05:00Z,5,25,45,run
2024-09-05T18:06:00Z,6,26,44,run
2024-09-05T18:07:00Z,7,27,43,run
2024-09-05T18:08:00Z,8,28,42,run
2024-09-05T18:09:00Z,9,29,41,run
`

type liveNominalQueryTarget struct {
	datasetRid    string
	datasetName   string
	assetRid      string
	channel       string
	dataScopeName string
	from          time.Time
	to            time.Time
}

type liveNominalAPIClients struct {
	workspace *rids.WorkspaceRid
	baseURL   string
	http      *http.Client
	token     bearertoken.Token
	asset     assetservice.AssetServiceClient
	event     eventapi.EventServiceClient
	writer    writerapi.NominalChannelWriterServiceClient
}

type liveNominalDataset struct {
	Rid rid.ResourceIdentifier `json:"rid"`
}

type liveNominalDatasetFile struct {
	IngestStatus liveNominalIngestStatus `json:"ingestStatus"`
}

type liveNominalIngestStatus struct {
	Type  string                        `json:"type"`
	Error *liveNominalIngestStatusError `json:"error,omitempty"`
}

type liveNominalIngestStatusError struct {
	ErrorType string `json:"errorType"`
	Message   string `json:"message"`
}

func liveNominalSettings(t *testing.T) backend.DataSourceInstanceSettings {
	t.Helper()

	if os.Getenv(liveNominalTestEnv) != "1" {
		t.Skipf("set %s=1 to run live Nominal API integration tests", liveNominalTestEnv)
	}

	apiKey := os.Getenv("NOMINAL_API_KEY")
	if apiKey == "" {
		t.Fatalf("NOMINAL_API_KEY is required when %s=1", liveNominalTestEnv)
	}

	baseURL := os.Getenv("NOMINAL_BASE_URL")
	if baseURL == "" {
		baseURL = defaultAPIBaseURL
	}

	jsonData, err := json.Marshal(map[string]any{"baseUrl": baseURL, "workspaceRid": os.Getenv("NOMINAL_WORKSPACE_RID")})
	if err != nil {
		t.Fatalf("failed to marshal datasource JSON: %v", err)
	}

	return backend.DataSourceInstanceSettings{
		ID:       1,
		UID:      "live-nominal-test",
		Name:     "Live Nominal Test",
		Type:     "nominaltest-nominalds-datasource",
		JSONData: jsonData,
		DecryptedSecureJSONData: map[string]string{
			"apiKey": apiKey,
		},
	}
}

func liveNominalDatasource(t *testing.T, settings backend.DataSourceInstanceSettings) *Datasource {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	instance, err := NewDatasource(ctx, settings)
	if err != nil {
		t.Fatalf("failed to create datasource: %v", err)
	}

	ds, ok := instance.(*Datasource)
	if !ok {
		t.Fatalf("expected *Datasource from NewDatasource, got %T", instance)
	}
	t.Cleanup(ds.Dispose)
	return ds
}

func TestLiveNominalCheckHealthIntegration(t *testing.T) {
	settings := liveNominalSettings(t)
	ds := liveNominalDatasource(t, settings)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	result, err := ds.CheckHealth(ctx, &backend.CheckHealthRequest{
		PluginContext: backend.PluginContext{
			DataSourceInstanceSettings: &settings,
		},
	})
	if err != nil {
		t.Fatalf("unexpected health check error: %v", err)
	}
	if result.Status != backend.HealthStatusOk {
		t.Fatalf("expected health status OK, got %s: %s", result.Status, result.Message)
	}
}

// TestLiveNominalRunSearch lists runs through the runs route with no filters.
func TestLiveNominalRunSearch(t *testing.T) {
	ds := liveNominalDatasource(t, liveNominalSettings(t))
	resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "runs", Method: http.MethodPost, Body: []byte(`{}`)})
	var runs []runItem
	if err := json.Unmarshal(resp.Body, &runs); resp.Status != http.StatusOK || err != nil {
		t.Fatalf("status %d, %v; body = %s", resp.Status, err, resp.Body)
	}
}

// TestLiveNominalQueries writes every fixture to one temporary dataset before waiting for ingest,
// so a run waits for ingest once.
func TestLiveNominalQueries(t *testing.T) {
	settings := liveNominalSettings(t)
	target := createLiveNominalQueryTarget(t, settings)
	ds := liveNominalDatasource(t, settings)
	asset := NominalQueryModel{AssetRid: target.assetRid, DataScopeName: target.dataScopeName}
	t.Run("Numeric", func(t *testing.T) { testLiveNominalNumeric(t, settings, ds, target, asset, liveNominalChannelName) })
	t.Run("LTTB", func(t *testing.T) { testLiveNominalLTTB(t, settings, ds, target, asset) })
	t.Run("String", func(t *testing.T) { testLiveNominalString(t, settings, ds, target, asset) })
	t.Run("Logs", func(t *testing.T) { testLiveNominalLogs(t, settings, ds, asset) })
	t.Run("Run", func(t *testing.T) { testLiveNominalRun(t, settings, ds, target) })
	t.Run("SQL", func(t *testing.T) { testLiveNominalSQL(t, settings, ds, target) })
	t.Run("SQLLogs", func(t *testing.T) { testLiveNominalSQLLogs(t, settings, ds, target) })
	t.Run("DataScopeSelection", func(t *testing.T) {
		for _, tc := range []struct{ scope, column string }{
			{target.dataScopeName, liveNominalChannelName},
			{liveNominalSecondaryScope, "humidity"},
		} {
			t.Run(tc.scope, func(t *testing.T) {
				source := NominalQueryModel{AssetRid: target.assetRid, DataScopeName: tc.scope}
				testLiveNominalNumeric(t, settings, ds, target, source, tc.column)
			})
		}
	})
	// The asset's primary data scope is target's dataset, so reading the dataset directly gives the same values.
	t.Run("Dataset", func(t *testing.T) {
		dataset := NominalQueryModel{DatasetRid: target.datasetRid}
		t.Run("Numeric", func(t *testing.T) { testLiveNominalNumeric(t, settings, ds, target, dataset, liveNominalChannelName) })
		t.Run("LTTB", func(t *testing.T) { testLiveNominalLTTB(t, settings, ds, target, dataset) })
		t.Run("String", func(t *testing.T) { testLiveNominalString(t, settings, ds, target, dataset) })
		t.Run("Logs", func(t *testing.T) { testLiveNominalLogs(t, settings, ds, dataset) })
		t.Run("Lookup", func(t *testing.T) { testLiveNominalDatasetLookup(t, ds, target) })
	})
}

// testLiveNominalRun creates a run of the asset that spans the CSV samples and the log lines, reads
// both through the run alone, and checks that a range before the run is answered as a miss.
func testLiveNominalRun(t *testing.T, settings backend.DataSourceInstanceSettings, ds *Datasource, target liveNominalQueryTarget) {
	config, err := models.LoadPluginSettings(settings)
	if err != nil {
		t.Fatal(err)
	}
	start, end := target.from, target.to
	if logStart := liveNominalLogBase.Add(-time.Minute); logStart.Before(start) {
		start = logStart
	}
	if logEnd := liveNominalLogBase.Add(time.Minute); logEnd.After(end) {
		end = logEnd
	}
	ctx, cancel := grpcContext(context.Background(), config)
	defer cancel()
	request := &runv1.CreateRunRequest{
		Title:     "grafana-plugin-live-run",
		StartTime: &runv1.UtcTimestamp{SecondsSinceEpoch: start.Unix()},
		EndTime:   &runv1.UtcTimestamp{SecondsSinceEpoch: end.Unix()},
		Assets:    []string{target.assetRid},
	}
	if config.WorkspaceRid != "" {
		request.Workspace = &config.WorkspaceRid
	}
	created, err := ds.runService.CreateRun(ctx, request)
	if err != nil {
		t.Fatalf("failed to create live Nominal run: %v", err)
	}
	runRid := created.GetRun().GetRid()
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := grpcContext(context.Background(), config)
		defer cleanupCancel()
		if _, err := ds.runService.ArchiveRun(cleanupCtx, &runv1.ArchiveRunRequest{Rid: runRid}); err != nil {
			t.Logf("failed to archive live Nominal run %s: %v", runRid, err)
		}
	})

	source := NominalQueryModel{RunRid: runRid, DataScopeName: target.dataScopeName}
	t.Run("Numeric", func(t *testing.T) { testLiveNominalNumeric(t, settings, ds, target, source, liveNominalChannelName) })
	t.Run("Logs", func(t *testing.T) { testLiveNominalLogs(t, settings, ds, source) })
	t.Run("Miss", func(t *testing.T) {
		query := source
		query.Channel = target.channel
		resp, err := ds.QueryData(context.Background(), liveQueryRequest(settings, query, backend.TimeRange{From: start.Add(-2 * time.Hour), To: start.Add(-time.Hour)}, 100))
		if err != nil {
			t.Fatal(err)
		}
		r := resp.Responses["A"]
		if r.Error != nil || len(r.Frames) != 1 || len(r.Frames[0].Fields) != 0 || r.Frames[0].Meta == nil || len(r.Frames[0].Meta.Notices) != 1 {
			t.Fatalf("want one fieldless frame with a notice, got %+v", r)
		}
	})
}

// testLiveNominalDatasetLookup finds target's dataset through the dataset picker's routes, by RID and
// by name, with bounds that cover the CSV samples.
func testLiveNominalDatasetLookup(t *testing.T, ds *Datasource, target liveNominalQueryTarget) {
	timestamps, _ := liveNominalCSVSamples(t, liveNominalChannelName)
	first, last := timestamps[0].UnixMilli(), timestamps[len(timestamps)-1].UnixMilli()
	for _, req := range []*backend.CallResourceRequest{
		{Path: "datasets-by-rid", Method: http.MethodPost, Body: []byte(`{"rids":["` + target.datasetRid + `"]}`)},
		{Path: "datasets", Method: http.MethodPost, Body: []byte(`{"searchText":"` + target.datasetName + `"}`)},
	} {
		resp := callResourceAndCapture(t, ds, req)
		var items []datasetItem
		var body any = &items
		if req.Path == "datasets" {
			body = &struct{ Datasets *[]datasetItem }{&items}
		}
		if err := json.Unmarshal(resp.Body, body); resp.Status != http.StatusOK || err != nil {
			t.Fatalf("%s: status %d, %v; body = %s", req.Path, resp.Status, err, resp.Body)
		}
		i := slices.IndexFunc(items, func(item datasetItem) bool { return item.Rid == target.datasetRid })
		if i < 0 {
			t.Fatalf("%s: %s not in %s", req.Path, target.datasetRid, resp.Body)
		}
		got := items[i]
		if got.Name != target.datasetName || got.StartMs == nil || got.EndMs == nil || *got.StartMs > first || *got.EndMs < last {
			t.Errorf("%s: got %s, want name %q and bounds covering [%d, %d]", req.Path, resp.Body, target.datasetName, first, last)
		}
	}
}

// testLiveNominalLogs reads the three lines writeLiveNominalLogs wrote, newest first, then scrolls on
// from "second". That page must hold only "first": it shares a millisecond with "second" and is older.
// It then filters by args and searches the message, and scrolls a filtered page.
func testLiveNominalLogs(t *testing.T, settings backend.DataSourceInstanceSettings, ds *Datasource, source NominalQueryModel) {
	base := liveNominalLogBase
	logQuery := func(filters []TagFilter) NominalQueryModel {
		query := source
		query.Channel, query.ChannelDataType, query.TagFilters = liveNominalLogChannel, ChannelDataTypeLog, filters
		return query
	}
	rowsReady := func(want int) func(backend.Responses) error {
		return func(responses backend.Responses) error {
			response := responses["A"]
			if response.Error != nil || len(response.Frames) != 1 {
				return fmt.Errorf("%d frames, error: %v", len(response.Frames), response.Error)
			}
			if rows := response.Frames[0].Rows(); rows != want {
				return fmt.Errorf("%d of %d log lines", rows, want)
			}
			return nil
		}
	}

	// readLogs polls until the query returns as many lines as want, then checks their messages.
	readLogs := func(name string, query NominalQueryModel, to time.Time, want []string) *data.Frame {
		request := liveQueryRequest(settings, query, backend.TimeRange{From: base.Add(-time.Minute), To: to}, 0)
		frame := pollLiveQuery(t, ds, request, rowsReady(len(want)))["A"].Frames[0]
		for i, w := range want {
			if got, _, _ := logRow(frame, i); got != w {
				t.Errorf("%s: row %d body = %q, want %q", name, i, got, w)
			}
		}
		return frame
	}

	query := logQuery(nil)
	frame := readLogs("first page, newest first", query, base.Add(time.Minute), []string{"third", "second", "first"})
	for i := range frame.Rows() {
		body, _, rawLabels := logRow(frame, i)
		labels := parseLogLabels(t, json.RawMessage(rawLabels))
		for key, want := range map[string]string{"level": "error", "host": liveNominalLogHost(body)} {
			if labels[key] != want {
				t.Errorf("row %d label %q = %q, want %q", i, key, labels[key], want)
			}
		}
	}

	// Grafana ends the next page at the start of the oldest shown line's millisecond.
	_, query.ScrollID, _ = logRow(frame, 1)
	next := readLogs("next page", query, base, []string{"first"})
	_, wantID, _ := logRow(frame, 2)
	if _, id, _ := logRow(next, 0); id != wantID {
		t.Errorf("next page row id = %s, want %s as on the first page", id, wantID)
	}

	hostFilter := func(operator string) []TagFilter {
		return []TagFilter{{Key: "host", Operator: operator, Values: []string{"h1"}}}
	}
	for _, tc := range []struct {
		name    string
		filters []TagFilter
		search  string
		mode    string
		want    []string
	}{
		{name: "host =", filters: hostFilter("="), want: []string{"third", "first"}},
		{name: "host !=", filters: hostFilter("!="), want: []string{"second"}},
		{name: "host =~", filters: hostFilter("=~"), want: []string{"third", "first"}},
		{name: "host !~", filters: hostFilter("!~"), want: []string{"second"}},
		{name: "rack =~ .* needs the arg", filters: []TagFilter{{Key: "rack", Operator: "=~", Values: []string{".*"}}}, want: []string{"third"}},
		{name: "rack != keeps lines without the arg", filters: []TagFilter{{Key: "rack", Operator: "!=", Values: []string{"r1"}}}, want: []string{"second", "first"}},
		{name: "contains search", search: "ECOND", mode: "contains", want: []string{"second"}},
		{name: "regex search", search: "^(fir|thi)", mode: "regex", want: []string{"third", "first"}},
		{name: "contains mid-word", search: "ECON", mode: "contains", want: []string{"second"}},
		{name: "host = and search", filters: hostFilter("="), search: "IRS", mode: "contains", want: []string{"first"}},
	} {
		filtered := logQuery(tc.filters)
		filtered.LogSearch, filtered.LogSearchMode = tc.search, tc.mode
		readLogs(tc.name, filtered, base.Add(time.Minute), tc.want)
	}

	// Only "third" has a rack arg. An ad hoc filter on an arg no line has is left out with a notice,
	// and one on an arg some lines have applies as usual.
	for _, tc := range []struct {
		name    string
		filter  TagFilter
		want    []string
		missing []string
	}{
		{name: "missing arg", filter: TagFilter{Key: "vehicle", Operator: tagOpIn, Values: []string{"v1"}}, want: []string{"third", "second", "first"}, missing: []string{"vehicle"}},
		{name: "present arg", filter: TagFilter{Key: "rack", Operator: tagOpIn, Values: []string{"r1"}}, want: []string{"third"}},
	} {
		adHoc := logQuery(nil)
		adHoc.AdHocFilters = []TagFilter{tc.filter}
		frame := readLogs("ad hoc "+tc.name, adHoc, base.Add(time.Minute), tc.want)
		var missing []string
		if custom, ok := frame.Meta.Custom.(map[string]any); ok {
			missing, _ = custom["missingAdHocArgs"].([]string)
		}
		if !slices.Equal(missing, tc.missing) || (len(frame.Meta.Notices) > 0) != (len(tc.missing) > 0) {
			t.Errorf("ad hoc %s: missing args %v and notices %v, want missing %v", tc.name, missing, frame.Meta.Notices, tc.missing)
		}
	}

	// With host = h1 the first page is "third", "first". Scrolling on from "third" ends the range at
	// its time, so the page holds only "first": "second" is in range but has another host.
	filtered := logQuery(hostFilter("="))
	page := readLogs("host = h1", filtered, base.Add(time.Minute), []string{"third", "first"})
	_, filtered.ScrollID, _ = logRow(page, 0)
	readLogs("filtered next page", filtered, base.Add(time.Second), []string{"first"})
}

// testLiveNominalNumeric queries the temperature channel of source and expects the values of column
// in liveNominalCSV.
func testLiveNominalNumeric(t *testing.T, settings backend.DataSourceInstanceSettings, ds *Datasource, target liveNominalQueryTarget, source NominalQueryModel, column string) {
	// 100 buckets over 11 minutes are under 7 s wide, so each one-per-minute sample has its own bucket.
	const buckets = 100
	query := source
	query.Channel = target.channel
	request := liveQueryRequest(settings, query, backend.TimeRange{From: target.from, To: target.to}, buckets)

	_, expected := liveNominalCSVSamples(t, column)
	response := pollLiveQuery(t, ds, request, func(responses backend.Responses) error {
		response := responses["A"]
		values := liveNominalValues(t, response)
		if len(values) > len(expected) {
			t.Fatalf("live query returned %d non-null values but the fixture ingested %d; the extra points come from upstream of the plugin", len(values), len(expected))
		}
		if response.Error != nil || len(values) < len(expected) {
			return fmt.Errorf("%d of %d non-null values, error: %v", len(values), len(expected), response.Error)
		}
		return nil
	})["A"]
	assertLiveNominalNumericResponse(t, response, target.channel, expected)
}

func testLiveNominalLTTB(t *testing.T, settings backend.DataSourceInstanceSettings, ds *Datasource, target liveNominalQueryTarget, source NominalQueryModel) {
	query := source
	query.Channel, query.ChannelDataType = target.channel, ChannelDataTypeNumeric
	query.Aggregations = []string{AggLTTB}
	request := liveQueryRequest(settings, query, backend.TimeRange{From: target.from, To: target.to}, 4)
	response := pollLiveQuery(t, ds, request, func(responses backend.Responses) error {
		response := responses["A"]
		if values := liveNominalValues(t, response); response.Error != nil || len(values) == 0 {
			return fmt.Errorf("no LTTB points, error: %v", response.Error)
		}
		return nil
	})["A"]
	frame := response.Frames[0]
	if want := target.channel + " (lttb)"; frame.Name != want {
		t.Fatalf("LTTB frame name %q, want %q", frame.Name, want)
	}
	n := frame.Fields[1].Len()
	if n != 4 {
		t.Fatalf("LTTB returned %d points, want 4", n)
	}
	firstPoint := time.Date(2024, 9, 5, 18, 0, 0, 0, time.UTC)
	// LTTB always keeps the first and last raw points.
	lastPoint := firstPoint.Add(9 * time.Minute)
	if got := frame.Fields[0].At(0).(time.Time); !got.Equal(firstPoint) {
		t.Fatalf("LTTB first point at %v, want %v", got, firstPoint)
	}
	if got := frame.Fields[0].At(n - 1).(time.Time); !got.Equal(lastPoint) {
		t.Fatalf("LTTB last point at %v, want %v", got, lastPoint)
	}
	for i := 0; i < frame.Fields[1].Len(); i++ {
		pointTime := frame.Fields[0].At(i).(time.Time)
		want := 20 + pointTime.Sub(firstPoint).Minutes()
		value, err := frame.Fields[1].FloatAt(i)
		if err != nil || value != want {
			t.Fatalf("LTTB returned %v (%v) at %v, want raw CSV value %v", value, err, pointTime, want)
		}
	}
}

func testLiveNominalString(t *testing.T, settings backend.DataSourceInstanceSettings, ds *Datasource, target liveNominalQueryTarget, source NominalQueryModel) {
	// 20 buckets over 11 minutes are about 34.7 s wide, so each one-per-minute sample has its own bucket.
	query := source
	query.Channel, query.ChannelDataType = "state", ChannelDataTypeString
	request := liveQueryRequest(settings, query, backend.TimeRange{From: target.from, To: target.to}, 20)
	want := []string{"idle", "idle", "idle", "idle", "idle", "run", "run", "run", "run", "run"}
	response := pollLiveQuery(t, ds, request, func(responses backend.Responses) error {
		response := responses["A"]
		if response.Error != nil || len(response.Frames) != 1 || len(response.Frames[0].Fields) != 2 {
			return fmt.Errorf("%d frames, error: %v", len(response.Frames), response.Error)
		}
		rows := response.Frames[0].Rows()
		if rows > len(want) {
			t.Fatalf("string query returned %d values, want %d", rows, len(want))
		}
		if rows < len(want) {
			return fmt.Errorf("%d of %d string values", rows, len(want))
		}
		return nil
	})["A"]
	timeField, valueField := response.Frames[0].Fields[0], response.Frames[0].Fields[1]
	var got []string
	for i := 0; i < valueField.Len(); i++ {
		got = append(got, valueField.At(i).(string))
		if tm := timeField.At(i).(time.Time); tm.After(target.to) {
			t.Errorf("row %d at %v is after the range end %v", i, tm, target.to)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("values = %v, want %v", got, want)
	}
}

func testLiveNominalSQL(t *testing.T, settings backend.DataSourceInstanceSettings, ds *Datasource, target liveNominalQueryTarget) {
	// The first point at 18:00 must be excluded, and 18:02 must be included.
	// Rounding either bound to seconds makes the row-count assertion fail.
	start := time.Date(2024, 9, 5, 18, 0, 0, 500000000, time.UTC)
	end := time.Date(2024, 9, 5, 18, 2, 0, 500000000, time.UTC)
	queries := []backend.DataQuery{
		{RefID: "A", TimeRange: backend.TimeRange{From: start, To: end}, Interval: time.Minute, JSON: mustMarshal(map[string]string{
			"queryType": queryTypeSQL, "format": "table",
			"rawSql": fmt.Sprintf("SELECT ts, value FROM points_double WHERE dataset_rid = '%s' AND channel = 'temperature' AND $__timeFilter(ts) ORDER BY ts", target.datasetRid),
		})},
		{RefID: "B", TimeRange: backend.TimeRange{From: start, To: end}, Interval: time.Minute, JSON: mustMarshal(map[string]string{
			"queryType": queryTypeSQL, "format": "timeseries",
			"rawSql": fmt.Sprintf("SELECT $__timeGroup(ts) AS \"time\", channel, AVG(value) AS \"value\" FROM points_double WHERE dataset_rid = '%s' AND channel IN ('temperature') AND $__timeFilter(ts) GROUP BY 1, 2 ORDER BY 1", target.datasetRid),
		})},
	}
	req := &backend.QueryDataRequest{PluginContext: backend.PluginContext{DataSourceInstanceSettings: &settings}, Queries: queries}
	responses := pollLiveQuery(t, ds, req, liveRowsReady(t, 2))
	for _, ref := range []string{"A", "B"} {
		response := responses[ref]
		if got := response.Frames[0].RefID; got != ref {
			t.Fatalf("frame for %s has RefID %q", ref, got)
		}
		for i, want := range []float64{21, 22} {
			got, valid := response.Frames[0].Fields[1].ConcreteAt(i)
			if !valid || got != want {
				t.Fatalf("%s row %d: got %v, want %v", ref, i, got, want)
			}
		}
	}
}

func testLiveNominalSQLLogs(t *testing.T, settings backend.DataSourceInstanceSettings, ds *Datasource, target liveNominalQueryTarget) {
	base := liveNominalLogBase
	queryJSON := map[string]string{
		"queryType": queryTypeSQL, "format": "logs",
		"rawSql": fmt.Sprintf("SELECT ts, channel, message, args FROM logs WHERE dataset_rid = '%s' AND $__timeFilter(ts) ORDER BY ts DESC LIMIT 10", target.datasetRid),
	}
	req := liveQueryRequest(settings, queryJSON, backend.TimeRange{From: base.Add(-time.Minute), To: base.Add(time.Minute)}, 0)

	frame := pollLiveQuery(t, ds, req, liveRowsReady(t, 3))["A"].Frames[0]
	for i, wantBody := range []string{"third", "second", "first"} {
		body, _, rawLabels := logRow(frame, i)
		if body != wantBody {
			t.Errorf("row %d body = %q, want %q (newest first)", i, body, wantBody)
		}
		labels := parseLogLabels(t, json.RawMessage(rawLabels))
		for key, want := range map[string]string{"channel": liveNominalLogChannel, "level": "error", "host": liveNominalLogHost(wantBody)} {
			if labels[key] != want {
				t.Errorf("row %d label %q = %q, want %q", i, key, labels[key], want)
			}
		}
	}

	// Infinite scroll continues from "first", the oldest line shown: Grafana ends the range at the
	// start of its millisecond, and the query carries the line's id. The page ends at that line's
	// time, inclusive, so it holds only "first". Without the id it would also hold "second", which
	// shares the millisecond.
	_, firstID, _ := logRow(frame, 2)
	nextJSON := maps.Clone(queryJSON)
	nextJSON["scrollId"] = firstID
	nextReq := liveQueryRequest(settings, nextJSON, backend.TimeRange{From: base.Add(-time.Minute), To: base}, 0)
	next := pollLiveQuery(t, ds, nextReq, liveRowsReady(t, 1))["A"].Frames[0]
	body, id, _ := logRow(next, 0)
	wantBody, wantID, _ := logRow(frame, 2)
	if body != wantBody || id != wantID {
		t.Errorf("next page row = %q with id %s, want %q with id %s as on the first page", body, id, wantBody, wantID)
	}
}

const liveNominalTagCSV = `timestamp,vehicle,speed
2024-09-05T18:00:00Z,a,10
2024-09-05T18:01:00Z,b,100
2024-09-05T18:02:00Z,a,11
2024-09-05T18:03:00Z,b,101
2024-09-05T18:04:00Z,a,12
2024-09-05T18:05:00Z,b,102
2024-09-05T18:06:00Z,a,13
2024-09-05T18:07:00Z,b,103
`

type liveNominalTagRow struct {
	timestamp time.Time
	vehicle   string
	speed     float64
}

// liveNominalTagRows parses liveNominalTagCSV.
func liveNominalTagRows(t *testing.T) []liveNominalTagRow {
	t.Helper()
	var rows []liveNominalTagRow
	for _, line := range strings.Split(strings.TrimSpace(liveNominalTagCSV), "\n")[1:] {
		fields := strings.Split(line, ",")
		timestamp, tsErr := time.Parse(time.RFC3339, fields[0])
		speed, speedErr := strconv.ParseFloat(fields[2], 64)
		if tsErr != nil || speedErr != nil {
			t.Fatalf("liveNominalTagCSV row %q: %v %v", line, tsErr, speedErr)
		}
		rows = append(rows, liveNominalTagRow{timestamp, fields[1], speed})
	}
	return rows
}

// liveNominalTagSpeeds returns the sorted speeds of the rows whose vehicle is, or is not, vehicle.
func liveNominalTagSpeeds(rows []liveNominalTagRow, vehicle string, match bool) []float64 {
	var speeds []float64
	for _, row := range rows {
		if (row.vehicle == vehicle) == match {
			speeds = append(speeds, row.speed)
		}
	}
	slices.Sort(speeds)
	return speeds
}

// TestLiveNominalTagFilters ingests two vehicles with disjoint speeds into a temporary dataset, then
// checks the tag filter on queries and the tag key and value routes. The dataset is archived when
// the test ends.
func TestLiveNominalTagFilters(t *testing.T) {
	settings := liveNominalSettings(t)
	skipUnlessLiveWritesAllowed(t, settings)
	ctx, cancel := context.WithDeadline(context.Background(), liveDeadline(t))
	defer cancel()

	clients := newLiveNominalAPIClients(t, settings)
	dataset := createTempLiveNominalDataset(t, ctx, clients, fmt.Sprintf("grafana-plugin-live-tags-%d", time.Now().UnixNano()))
	fileID := ingestLiveNominalCSV(t, ctx, clients, dataset.Rid, liveNominalTagCSV, map[string]string{"vehicle": "vehicle"})
	waitForLiveNominalIngest(t, ctx, clients, dataset.Rid, fileID)
	ds := liveNominalDatasource(t, settings)

	rows := liveNominalTagRows(t)
	from, to := rows[0].timestamp.Add(-time.Minute), rows[len(rows)-1].timestamp.Add(time.Minute)
	tagRange := backend.TimeRange{From: from, To: to}
	queryValues := func(t *testing.T, operator string, want int) []float64 {
		query := NominalQueryModel{
			DatasetRid: dataset.Rid.String(),
			Channel:    "speed",
			TagFilters: []TagFilter{{Key: "vehicle", Operator: operator, Values: []string{"a"}}},
		}
		response := pollLiveQuery(t, ds, liveQueryRequest(settings, query, tagRange, 100), func(responses backend.Responses) error {
			response := responses["A"]
			got := len(liveNominalValues(t, response))
			if got > want {
				t.Fatalf("vehicle %s a returned %d values, want %d", operator, got, want)
			}
			if response.Error != nil || got < want {
				return fmt.Errorf("%d of %d values, error: %v", got, want, response.Error)
			}
			return nil
		})["A"]
		values := liveNominalValues(t, response)
		slices.Sort(values)
		return values
	}
	for _, tc := range []struct {
		operator string
		match    bool
	}{{tagOpIn, true}, {tagOpNotIn, false}} {
		t.Run("Query"+tc.operator, func(t *testing.T) {
			want := liveNominalTagSpeeds(rows, "a", tc.match)
			if got := queryValues(t, tc.operator, len(want)); !slices.Equal(got, want) {
				t.Fatalf("vehicle %s a values = %v, want %v", tc.operator, got, want)
			}
		})
	}

	// Split by vehicle gives one frame per vehicle, labeled with it, holding only its values.
	for _, tc := range []struct {
		name         string
		aggregations []string
	}{{"SplitBucketed", nil}, {"SplitLTTB", []string{AggLTTB}}} {
		t.Run(tc.name, func(t *testing.T) {
			query := NominalQueryModel{
				DatasetRid:   dataset.Rid.String(),
				Channel:      "speed",
				Aggregations: tc.aggregations,
				SplitByTags:  []string{"vehicle"},
			}
			response := pollLiveQuery(t, ds, liveQueryRequest(settings, query, tagRange, 100), func(responses backend.Responses) error {
				response := responses["A"]
				if response.Error != nil || len(response.Frames) < 2 || len(liveNominalValues(t, response)) == 0 {
					return fmt.Errorf("%d frames, error: %v", len(response.Frames), response.Error)
				}
				return nil
			})["A"]
			if len(response.Frames) != 2 {
				t.Fatalf("split by vehicle returned %d frames, want 2", len(response.Frames))
			}
			for _, vehicle := range []string{"a", "b"} {
				var frame *data.Frame
				for _, candidate := range response.Frames {
					if len(candidate.Fields) > 1 && candidate.Fields[1].Labels["vehicle"] == vehicle {
						frame = candidate
					}
				}
				if frame == nil {
					t.Fatalf("no frame labeled vehicle=%s", vehicle)
				}
				wantSpeeds := liveNominalTagSpeeds(rows, vehicle, true)
				low, high := wantSpeeds[0], wantSpeeds[len(wantSpeeds)-1]
				got := liveNominalValues(t, backend.DataResponse{Frames: data.Frames{frame}})
				if len(got) == 0 {
					t.Errorf("vehicle %s frame has no values", vehicle)
				}
				for _, value := range got {
					if value < low || value > high {
						t.Errorf("vehicle %s value %v is outside its range [%v, %v]", vehicle, value, low, high)
					}
				}
			}
		})
	}

	// searchTagRoute calls a tag route until its values include every wanted one, since a new
	// dataset's tags may not be searchable yet.
	searchTagRoute := func(t *testing.T, path string, body map[string]any, want []string) []string {
		body["sources"], body["channel"] = []map[string]string{{"datasetRid": dataset.Rid.String()}}, "speed"
		body["from"], body["to"] = from.UnixMilli(), to.UnixMilli()
		for {
			resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: path, Method: http.MethodPost, Body: mustMarshal(body)})
			var out tagSearchResponse
			if err := json.Unmarshal(resp.Body, &out); resp.Status != http.StatusOK || err != nil {
				t.Fatalf("%s: status %d, %v; body = %s", path, resp.Status, err, resp.Body)
			}
			if !slices.ContainsFunc(want, func(v string) bool { return !slices.Contains(out.Values, v) }) {
				return out.Values
			}
			if time.Now().After(liveDeadline(t)) {
				t.Fatalf("%s did not return %v in time; last values %v", path, want, out.Values)
			}
			time.Sleep(5 * time.Second)
		}
	}
	t.Run("TagKeys", func(t *testing.T) {
		searchTagRoute(t, "tag-keys", map[string]any{}, []string{"vehicle"})
	})
	t.Run("TagValues", func(t *testing.T) {
		got := searchTagRoute(t, "tag-values", map[string]any{"key": "vehicle"}, []string{"a", "b"})
		slices.Sort(got)
		if want := []string{"a", "b"}; !slices.Equal(got, want) {
			t.Fatalf("vehicle values = %v, want %v", got, want)
		}
	})
}

// skipUnlessLiveWritesAllowed skips tests that create resources unless a non-default base URL is
// set or writes to the default one are explicitly allowed.
func skipUnlessLiveWritesAllowed(t *testing.T, settings backend.DataSourceInstanceSettings) {
	t.Helper()
	if liveNominalBaseURLFromSettings(t, settings) == defaultAPIBaseURL && os.Getenv("NOMINAL_ALLOW_DEFAULT_LIVE_WRITES") != "1" {
		t.Skip("live QueryData test creates temporary Nominal resources; set NOMINAL_BASE_URL explicitly or NOMINAL_ALLOW_DEFAULT_LIVE_WRITES=1 to use the default URL")
	}
}

// createTempLiveNominalDataset creates a dataset that is archived when the test ends.
func createTempLiveNominalDataset(t *testing.T, ctx context.Context, clients liveNominalAPIClients, name string) liveNominalDataset {
	t.Helper()

	isV2Dataset := true
	dataset, err := clients.createDataset(ctx, name, isV2Dataset)
	if err != nil {
		t.Fatalf("failed to create live Nominal dataset: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		if err := clients.archiveDataset(cleanupCtx, dataset.Rid); err != nil {
			t.Logf("failed to archive live Nominal dataset %s: %v", dataset.Rid, err)
		}
	})
	return dataset
}

// TestLiveNominalEvents creates an asset with an instant event and an event with a duration, then
// checks the annotation frame and a label filter. Resources are archived when the test ends.
func TestLiveNominalEvents(t *testing.T) {
	settings := liveNominalSettings(t)
	skipUnlessLiveWritesAllowed(t, settings)
	clients := newLiveNominalAPIClients(t, settings)
	ds := liveNominalDatasource(t, settings)

	ctx, cancel := context.WithDeadline(context.Background(), liveDeadline(t))
	defer cancel()
	asset, err := clients.asset.CreateAsset(ctx, clients.token, assetapi.CreateAssetRequest{
		Title:     fmt.Sprintf("grafana-plugin-live-events-%d", time.Now().UnixNano()),
		Workspace: clients.workspace,
	})
	if err != nil {
		t.Fatalf("failed to create live Nominal asset: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		if err := clients.asset.Archive(cleanupCtx, clients.token, asset.Rid, nil); err != nil {
			t.Logf("failed to archive live Nominal asset %s: %v", asset.Rid, err)
		}
	})

	base := liveNominalLogBase
	newEvent := func(name string, offset, duration time.Duration, labels ...nominalapi.Label) eventapi.CreateEvent {
		return eventapi.CreateEvent{
			AssetRids: []ridsapi.AssetRid{asset.Rid},
			Timestamp: timestampFromTime(base.Add(offset)),
			Duration:  runapi.Duration{Seconds: safelong.SafeLong(duration / time.Second)},
			Name:      name,
			Type:      eventapi.New_EventType(eventapi.EventType_INFO),
			Labels:    labels,
		}
	}
	var eventRids []rids.EventRid
	t.Cleanup(func() {
		if len(eventRids) == 0 {
			return
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		if err := clients.event.BatchArchiveEvent(cleanupCtx, clients.token, eventRids); err != nil {
			t.Logf("failed to archive live Nominal events: %v", err)
		}
	})
	for _, create := range []eventapi.CreateEvent{
		newEvent("instant", 0, 0, "live-a"),
		newEvent("span", time.Minute, 2*time.Minute, "live-b"),
	} {
		created, err := clients.event.CreateEvent(ctx, clients.token, create)
		if err != nil {
			t.Fatalf("failed to create live Nominal event %q: %v", create.Name, err)
		}
		eventRids = append(eventRids, created.Rid)
	}

	run := func(timeRange backend.TimeRange, want int, labels ...string) *data.Frame {
		req := liveQueryRequest(settings, map[string]any{"queryType": queryTypeEvents, "assetRids": []string{asset.Rid.String()}, "eventLabels": labels}, timeRange, 0)
		return pollLiveQuery(t, ds, req, liveRowsReady(t, want))["A"].Frames[0]
	}
	type row struct {
		time, timeEnd int64
		title, tags   string
	}
	rows := func(frame *data.Frame) []row {
		out := make([]row, frame.Rows())
		for i := range out {
			out[i] = row{
				time:    frame.Fields[0].At(i).(time.Time).Unix(),
				timeEnd: frame.Fields[1].At(i).(time.Time).Unix(),
				title:   frame.Fields[2].At(i).(string),
				tags:    string(frame.Fields[4].At(i).(json.RawMessage)),
			}
		}
		return out
	}
	instant := row{base.Unix(), base.Unix(), "instant", `["live-a","INFO"]`}
	span := row{base.Add(time.Minute).Unix(), base.Add(3 * time.Minute).Unix(), "span", `["live-b","INFO"]`}

	full := backend.TimeRange{From: base.Add(-time.Minute), To: base.Add(5 * time.Minute)}
	if got := rows(run(full, 2)); !slices.Equal(got, []row{span, instant}) {
		t.Errorf("rows = %+v, want %+v", got, []row{span, instant})
	}
	if got := rows(run(full, 1, "live-b")); !slices.Equal(got, []row{span}) {
		t.Errorf("rows = %+v, want %+v", got, []row{span})
	}
	// The span starts before this range and ends inside it; the instant event is before it.
	if got := rows(run(backend.TimeRange{From: base.Add(2 * time.Minute), To: base.Add(5 * time.Minute)}, 1)); !slices.Equal(got, []row{span}) {
		t.Errorf("rows = %+v, want %+v", got, []row{span})
	}
}

func createLiveNominalQueryTarget(t *testing.T, settings backend.DataSourceInstanceSettings) liveNominalQueryTarget {
	t.Helper()

	ctx, cancel := context.WithDeadline(context.Background(), liveDeadline(t))
	defer cancel()

	skipUnlessLiveWritesAllowed(t, settings)

	clients := newLiveNominalAPIClients(t, settings)
	name := fmt.Sprintf("grafana-plugin-live-%d", time.Now().UnixNano())
	dataset := createTempLiveNominalDataset(t, ctx, clients, name)
	secondary := createTempLiveNominalDataset(t, ctx, clients, name+"-"+liveNominalSecondaryScope)

	asset, err := clients.asset.CreateAsset(ctx, clients.token, assetapi.CreateAssetRequest{
		Title:     name,
		Workspace: clients.workspace,
	})
	if err != nil {
		t.Fatalf("failed to create live Nominal asset: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		if err := clients.asset.Archive(cleanupCtx, clients.token, asset.Rid, nil); err != nil {
			t.Logf("failed to archive live Nominal asset %s: %v", asset.Rid, err)
		}
	})

	_, err = clients.asset.AddDataScopesToAsset(ctx, clients.token, asset.Rid, assetapi.AddDataScopesToAssetRequest{
		DataScopes: []assetapi.CreateAssetDataScope{
			{
				DataScopeName: scoutapi.DataSourceRefName(liveNominalDataScopeName),
				DataSource:    runapi.NewDataSourceFromDataset(rids.DatasetRid(dataset.Rid)),
				SeriesTags:    map[nominalapi.TagName]nominalapi.TagValue{},
			},
			{
				DataScopeName: scoutapi.DataSourceRefName(liveNominalSecondaryScope),
				DataSource:    runapi.NewDataSourceFromDataset(rids.DatasetRid(secondary.Rid)),
				SeriesTags:    map[nominalapi.TagName]nominalapi.TagValue{},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to add live Nominal data scope: %v", err)
	}

	fileID := ingestLiveNominalCSV(t, ctx, clients, dataset.Rid, liveNominalCSV, nil)
	secondaryCSV := strings.Replace(liveNominalCSV, "temperature,humidity", "humidity,temperature", 1)
	secondaryFileID := ingestLiveNominalCSV(t, ctx, clients, secondary.Rid, secondaryCSV, nil)
	writeLiveNominalLogs(t, ctx, clients, dataset.Rid)
	waitForLiveNominalIngest(t, ctx, clients, dataset.Rid, fileID)
	waitForLiveNominalIngest(t, ctx, clients, secondary.Rid, secondaryFileID)

	from, to := liveNominalCSVTimeRange(t)
	return liveNominalQueryTarget{
		datasetRid:    dataset.Rid.String(),
		datasetName:   name,
		assetRid:      asset.Rid.String(),
		channel:       liveNominalChannelName,
		dataScopeName: liveNominalDataScopeName,
		from:          from,
		to:            to,
	}
}

func writeLiveNominalLogs(t *testing.T, ctx context.Context, clients liveNominalAPIClients, datasetRid rid.ResourceIdentifier) {
	t.Helper()
	logs := make([]writerapi.LogPoint, len(liveNominalLogLines))
	for i, line := range liveNominalLogLines {
		args := map[string]string{"level": "error", "host": line.host}
		if line.rack != "" {
			args["rack"] = line.rack
		}
		logs[i] = writerapi.LogPoint{Timestamp: timestampFromTime(liveNominalLogBase.Add(line.offset)), Value: writerapi.LogValue{Message: line.message, Args: args}}
	}
	err := clients.writer.WriteLogs(ctx, clients.token, rids.NominalDataSourceOrDatasetRid(datasetRid), writerapi.WriteLogsRequest{
		Channel: new(nominalapi.Channel(liveNominalLogChannel)),
		Logs:    logs,
	})
	if err != nil {
		t.Fatalf("failed to write live logs: %v", err)
	}
}

// liveDeadline is when live waits must stop: a minute before the test deadline, since a test
// timeout skips t.Cleanup and leaks the temporary resources.
func liveDeadline(t *testing.T) time.Time {
	deadline, ok := t.Deadline()
	if !ok {
		deadline = time.Now().Add(5 * time.Minute)
	}
	return deadline.Add(-time.Minute)
}

// liveQueryRequest wraps one query, with RefID A, in a request to the live data source.
func liveQueryRequest(settings backend.DataSourceInstanceSettings, query any, timeRange backend.TimeRange, maxPoints int64) *backend.QueryDataRequest {
	return &backend.QueryDataRequest{
		PluginContext: backend.PluginContext{DataSourceInstanceSettings: &settings},
		Queries:       []backend.DataQuery{{RefID: "A", JSON: mustMarshal(query), TimeRange: timeRange, MaxDataPoints: maxPoints}},
	}
}

// pollLiveQuery repeats req until ready returns nil and returns those responses. A query right
// after a write may not see it yet, and a later query may.
func pollLiveQuery(t *testing.T, ds *Datasource, req *backend.QueryDataRequest, ready func(backend.Responses) error) backend.Responses {
	t.Helper()
	const queryTimeout = 30 * time.Second
	const interval = 5 * time.Second
	deadline := liveDeadline(t)
	start := time.Now()
	attempts := 0
	var notReady error
	for time.Until(deadline) >= queryTimeout {
		attempts++
		ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
		resp, err := ds.QueryData(ctx, req)
		timedOut := ctx.Err() != nil
		cancel()
		switch {
		case timedOut:
			notReady = fmt.Errorf("attempt exceeded %s", queryTimeout)
		case err != nil:
			t.Fatalf("unexpected QueryData error: %v", err)
		default:
			for _, query := range req.Queries {
				if _, ok := resp.Responses[query.RefID]; !ok {
					t.Fatalf("missing response for query %s; got refs %v", query.RefID, responseRefs(resp))
				}
			}
			if notReady = ready(resp.Responses); notReady == nil {
				return resp.Responses
			}
		}
		t.Logf("live query attempt %d not ready, retrying in %s: %v", attempts, interval, notReady)
		time.Sleep(interval)
	}
	t.Fatalf("live query not ready after %d attempts over %s: %v", attempts, time.Since(start).Round(time.Second), notReady)
	return nil
}

// liveRowsReady accepts responses once each has one frame with want rows. Not found is
// retried, since a new resource may not be queryable yet. Any other error, or more rows than want,
// fails at once.
func liveRowsReady(t *testing.T, want int) func(backend.Responses) error {
	return func(responses backend.Responses) error {
		for _, ref := range slices.Sorted(maps.Keys(responses)) {
			response := responses[ref]
			if response.Error != nil {
				if response.Status != backend.StatusNotFound {
					t.Fatalf("unexpected error for %s (status %d): %v", ref, response.Status, response.Error)
				}
				return fmt.Errorf("%s: %v", ref, response.Error)
			}
			if len(response.Frames) != 1 {
				t.Fatalf("expected one frame for %s, got %d", ref, len(response.Frames))
			}
			if rows := response.Frames[0].Rows(); rows > want {
				t.Fatalf("%s returned %d rows, want %d", ref, rows, want)
			} else if rows < want {
				return fmt.Errorf("%s: %d of %d rows", ref, rows, want)
			}
		}
		return nil
	}
}

func responseRefs(resp *backend.QueryDataResponse) []string {
	refs := make([]string, 0, len(resp.Responses))
	for refID := range resp.Responses {
		refs = append(refs, refID)
	}
	sort.Strings(refs)
	return refs
}

func liveNominalBaseURLFromSettings(t *testing.T, settings backend.DataSourceInstanceSettings) string {
	t.Helper()

	var jsonData struct {
		BaseURL string `json:"baseUrl"`
	}
	if len(settings.JSONData) > 0 {
		if err := json.Unmarshal(settings.JSONData, &jsonData); err != nil {
			t.Fatalf("failed to unmarshal datasource JSONData: %v", err)
		}
	}

	baseURL := jsonData.BaseURL
	if baseURL == "" {
		baseURL = defaultAPIBaseURL
	}
	return strings.TrimSuffix(baseURL, "/")
}

func newLiveNominalAPIClients(t *testing.T, settings backend.DataSourceInstanceSettings) liveNominalAPIClients {
	t.Helper()

	apiKey := settings.DecryptedSecureJSONData["apiKey"]
	if apiKey == "" {
		t.Fatal("apiKey missing from live Nominal settings")
	}

	conjureClient, err := conjurehttpclient.NewClient(
		conjurehttpclient.WithBaseURLs([]string{liveNominalBaseURLFromSettings(t, settings)}),
	)
	if err != nil {
		t.Fatalf("failed to create live Nominal API client: %v", err)
	}

	var config struct {
		WorkspaceRid string `json:"workspaceRid"`
	}
	if err := json.Unmarshal(settings.JSONData, &config); err != nil {
		t.Fatal(err)
	}
	workspace, err := parseWorkspaceRid(config.WorkspaceRid)
	if err != nil {
		t.Fatal(err)
	}
	return liveNominalAPIClients{
		workspace: workspace,
		baseURL:   liveNominalBaseURLFromSettings(t, settings),
		http:      &http.Client{Timeout: 30 * time.Second},
		token:     bearertoken.Token(apiKey),
		asset:     assetservice.NewAssetServiceClient(conjureClient),
		event:     eventapi.NewEventServiceClient(conjureClient),
		writer:    writerapi.NewNominalChannelWriterServiceClient(conjureClient),
	}
}

func (c liveNominalAPIClients) createDataset(ctx context.Context, name string, isV2Dataset bool) (liveNominalDataset, error) {
	var dataset liveNominalDataset
	request := map[string]any{
		"name":           name,
		"metadata":       map[string]string{},
		"originMetadata": map[string]any{},
		"labels":         []string{},
		"properties":     map[string]string{},
		"markingRids":    []string{},
		"isV2Dataset":    isV2Dataset,
	}
	if c.workspace != nil {
		request["workspace"] = c.workspace.String()
	}
	err := c.doJSON(ctx, http.MethodPost, "/catalog/v1/datasets", request, &dataset)
	return dataset, err
}

func (c liveNominalAPIClients) archiveDataset(ctx context.Context, datasetRid rid.ResourceIdentifier) error {
	path := fmt.Sprintf("/catalog/v1/datasets/%s/archive", url.PathEscape(datasetRid.String()))
	return c.doJSON(ctx, http.MethodPost, path, nil, nil)
}

func (c liveNominalAPIClients) getDatasetFile(ctx context.Context, datasetRid rid.ResourceIdentifier, fileID nominaldatasource.DatasetFileId) (liveNominalDatasetFile, error) {
	path := fmt.Sprintf(
		"/catalog/v1/dataset/%s/file/%s",
		url.PathEscape(datasetRid.String()),
		url.PathEscape(fileID.String()),
	)
	var file liveNominalDatasetFile
	err := c.doJSON(ctx, http.MethodGet, path, nil, &file)
	return file, err
}

func (c liveNominalAPIClients) doJSON(ctx context.Context, method, path string, requestBody any, responseBody any) error {
	var body io.Reader
	if requestBody != nil {
		jsonBytes, err := json.Marshal(requestBody)
		if err != nil {
			return fmt.Errorf("marshal request body: %w", err)
		}
		body = bytes.NewReader(jsonBytes)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", c.token))
	if requestBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%s %s failed with %s: %s", method, path, resp.Status, strings.TrimSpace(string(bodyBytes)))
	}

	if responseBody == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(responseBody); err != nil {
		return fmt.Errorf("decode response body: %w", err)
	}
	return nil
}

// ingestLiveNominalCSV ingests csv. Each tagColumns column, if any, becomes the tag named by its key.
func ingestLiveNominalCSV(t *testing.T, ctx context.Context, clients liveNominalAPIClients, datasetRid rid.ResourceIdentifier, csv string, tagColumns map[string]string) nominaldatasource.DatasetFileId {
	t.Helper()

	csvBytes := []byte(csv)
	query := url.Values{}
	query.Set("fileName", "grafana-plugin-live.csv")
	query.Set("sizeBytes", strconv.Itoa(len(csvBytes)))
	if clients.workspace != nil {
		query.Set("workspace", clients.workspace.String())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, clients.baseURL+"/upload/v1/upload-file?"+query.Encode(), bytes.NewReader(csvBytes))
	if err != nil {
		t.Fatalf("failed to create live Nominal CSV upload request: %v", err)
	}
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", clients.token))
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := clients.http.Do(req)
	if err != nil {
		t.Fatalf("failed to upload live Nominal CSV: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		t.Fatalf("failed to upload live Nominal CSV: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	var s3Path string
	if err := json.NewDecoder(resp.Body).Decode(&s3Path); err != nil {
		t.Fatalf("failed to decode live Nominal CSV upload response: %v", err)
	}

	request := map[string]any{"options": map[string]any{
		"type": "csv",
		"csv": map[string]any{
			"source":               map[string]any{"type": "s3", "s3": map[string]any{"path": s3Path}},
			"target":               map[string]any{"type": "existing", "existing": map[string]any{"datasetRid": datasetRid}},
			"timestampMetadata":    map[string]any{"seriesName": "timestamp", "timestampType": map[string]any{"type": "absolute", "absolute": map[string]any{"type": "iso8601", "iso8601": map[string]any{}}}},
			"channelPrefix":        nil,
			"channelNameOverrides": map[string]string{},
			"excludeColumns":       []string{},
			"tagColumns":           tagColumns,
		},
	}}
	var response struct {
		Details struct {
			Type    string `json:"type"`
			Dataset struct {
				DatasetFileID *nominaldatasource.DatasetFileId `json:"datasetFileId"`
			} `json:"dataset"`
		} `json:"details"`
	}
	if err := clients.doJSON(ctx, http.MethodPost, "/ingest/v1/ingest", request, &response); err != nil {
		t.Fatalf("failed to ingest live Nominal CSV: %v", err)
	}
	if response.Details.Type != "dataset" || response.Details.Dataset.DatasetFileID == nil {
		t.Fatalf("expected dataset file id in ingest response, got details type %q", response.Details.Type)
	}
	return *response.Details.Dataset.DatasetFileID
}

func waitForLiveNominalIngest(t *testing.T, ctx context.Context, clients liveNominalAPIClients, datasetRid rid.ResourceIdentifier, fileID nominaldatasource.DatasetFileId) {
	t.Helper()

	start := time.Now()
	var lastStatus string
	var lastErr error
	for {
		file, err := clients.getDatasetFile(ctx, datasetRid, fileID)
		if err == nil {
			complete, statusErr := file.IngestStatus.isComplete()
			if statusErr != nil {
				t.Fatalf("live Nominal ingest failed: %v", statusErr)
			}
			if complete {
				t.Logf("live Nominal CSV ingest completed after %s", time.Since(start).Round(time.Second))
				return
			}
			lastStatus = file.IngestStatus.Type
		} else {
			lastErr = err
		}

		select {
		case <-ctx.Done():
			t.Fatalf("live Nominal CSV ingest not complete after %s; last status %q, last error: %v",
				time.Since(start).Round(time.Second), lastStatus, lastErr)
		case <-time.After(2 * time.Second):
		}
	}
}

func (s liveNominalIngestStatus) isComplete() (bool, error) {
	switch s.Type {
	case "success", "deletionInProgress", "deleted":
		return true, nil
	case "inProgress":
		return false, nil
	case "error":
		if s.Error == nil {
			return false, fmt.Errorf("ingest failed without error details")
		}
		return false, fmt.Errorf("%s: %s", s.Error.ErrorType, s.Error.Message)
	default:
		return false, fmt.Errorf("unknown ingest status %q", s.Type)
	}
}

// liveNominalCSVSamples reads fixture timestamps and the values of one column.
func liveNominalCSVSamples(t *testing.T, name string) ([]time.Time, []float64) {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(liveNominalCSV), "\n")
	column := slices.Index(strings.Split(lines[0], ","), name)
	if column < 0 {
		t.Fatalf("liveNominalCSV has no %q column", name)
	}
	var timestamps []time.Time
	var values []float64
	for _, line := range lines[1:] {
		fields := strings.Split(line, ",")
		timestamp, err := time.Parse(time.RFC3339, fields[0])
		if err != nil {
			t.Fatalf("liveNominalCSV timestamp %q: %v", fields[0], err)
		}
		value, err := strconv.ParseFloat(fields[column], 64)
		if err != nil {
			t.Fatalf("liveNominalCSV %s %q: %v", name, fields[column], err)
		}
		timestamps = append(timestamps, timestamp)
		values = append(values, value)
	}
	return timestamps, values
}

// liveNominalCSVTimeRange pads the fixture's time range.
func liveNominalCSVTimeRange(t *testing.T) (time.Time, time.Time) {
	timestamps, _ := liveNominalCSVSamples(t, liveNominalChannelName)
	return timestamps[0].Add(-time.Minute), timestamps[len(timestamps)-1].Add(time.Minute)
}

// liveNominalValues collects the concrete numeric values from the response.
func liveNominalValues(t *testing.T, response backend.DataResponse) []float64 {
	t.Helper()
	var values []float64
	for _, frame := range response.Frames {
		if len(frame.Fields) < 2 {
			continue
		}
		field := frame.Fields[1]
		for i := 0; i < field.Len(); i++ {
			raw, ok := field.ConcreteAt(i)
			if !ok {
				continue
			}
			value, isFloat := raw.(float64)
			if !isFloat {
				t.Fatalf("expected live query value to be numeric, got %T", raw)
			}
			values = append(values, value)
		}
	}
	return values
}

func assertLiveNominalNumericResponse(t *testing.T, response backend.DataResponse, channel string, expected []float64) {
	t.Helper()

	if len(response.Frames) == 0 {
		t.Fatalf("expected at least one frame for live query")
	}
	frame := response.Frames[0]
	if frame.Name != channel {
		t.Fatalf("expected live query frame name %q, got %q", channel, frame.Name)
	}
	if len(frame.Fields) < 2 {
		t.Fatalf("expected live query frame to contain time and value fields, got %d fields", len(frame.Fields))
	}
	if frame.Rows() != len(expected) {
		t.Fatalf("expected one row per ingested sample and no empty buckets, got %d rows for %d samples", frame.Rows(), len(expected))
	}

	values := liveNominalValues(t, response)
	if !slices.Equal(values, expected) {
		t.Fatalf("expected live query values to match the ingested CSV %v, got %v", expected, values)
	}
}
