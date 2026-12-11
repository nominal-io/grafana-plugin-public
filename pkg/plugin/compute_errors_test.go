package plugin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	conjurehttpclient "github.com/palantir/conjure-go-runtime/v2/conjure-go-client/httpclient"
)

// queryComputeServer runs one log query, which the Conjure compute service serves, through a real
// Conjure client against serverURL.
func queryComputeServer(t *testing.T, serverURL string, timeout time.Duration) backend.DataResponse {
	t.Helper()
	client, err := newConjureClient(serverURL, conjurehttpclient.WithHTTPTimeout(2*timeout))
	if err != nil {
		t.Fatal(err)
	}
	ds := withCatalog(&Datasource{
		settings:       testDatasourceSettings(),
		computeService: computeapi1.NewComputeServiceClient(client),
		computeTimeout: timeout,
	})
	queries := []backend.DataQuery{{
		RefID: "A",
		JSON:  mustMarshal(NominalQueryModel{AssetRid: "ri.scout.main.asset.1", Channel: "temp1", DataScopeName: "ds1", ChannelDataType: ChannelDataTypeLog}),
		TimeRange: backend.TimeRange{
			From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
			To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
		},
	}}
	resp, err := ds.QueryData(context.Background(), newQueryRequest(queries))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return resp.Responses["A"]
}

func TestComputeTimeoutIsReportedOnceAsTimeout(t *testing.T) {
	var requests atomic.Int64
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/compute/v2/compute/batch" {
			requests.Add(1)
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	const timeout = 300 * time.Millisecond
	got := queryComputeServer(t, server.URL, timeout)
	if got.Status != backend.StatusTimeout || got.ErrorSource != backend.ErrorSourceDownstream {
		t.Errorf("status = %v, source = %v; want timeout from downstream", got.Status, got.ErrorSource)
	}
	if want := "Compute query timed out after 0.3s. Narrow the time range."; got.Error == nil || got.Error.Error() != want {
		t.Errorf("error = %v, want %q", got.Error, want)
	}
	if n := requests.Load(); n != 1 {
		t.Errorf("compute requests = %d, want 1", n)
	}
}

// A failed compute call keeps the status Nominal answered with, so a 401 reaches the frontend's
// sign-in notice and a Nominal error is not counted against the plugin.
func TestComputeRequestErrorStatus(t *testing.T) {
	const instanceID = "00000000-0000-0000-0000-000000000001"
	conjureBody := func(code, name string) string {
		return `{"errorCode":"` + code + `","errorName":"` + name + `","errorInstanceId":"` + instanceID + `","parameters":{}}`
	}
	tests := []struct {
		name         string
		status       int // 0 means no server answers
		contentType  string
		body         string
		wantStatus   backend.Status
		wantError    string
		wantRequests int64
	}{
		{"conjure 401", 401, "application/json", conjureBody("UNAUTHORIZED", "Default:Unauthorized"), 401,
			"Batch compute failed: UNAUTHORIZED Default:Unauthorized (errorInstanceId: " + instanceID + ")", 1},
		{"conjure 403", 403, "application/json", conjureBody("PERMISSION_DENIED", "Default:PermissionDenied"), 403,
			"Batch compute failed: PERMISSION_DENIED Default:PermissionDenied (errorInstanceId: " + instanceID + ")", 1},
		{"conjure 400", 400, "application/json", conjureBody("INVALID_ARGUMENT", "Compute:TooManySubrequests"), 400,
			"Batch compute failed: INVALID_ARGUMENT Compute:TooManySubrequests (errorInstanceId: " + instanceID + ")", 1},
		{"401 HTML page", 401, "text/html", "<html>Unauthorized</html>", 401, "Batch compute failed: API returned status 401", 1},
		{"404 empty body", 404, "", "", 404, "Batch compute failed: API returned status 404", 1},
		// The client retries a 429 or 503 once before it gives up.
		{"429 rate limit", 429, "text/plain", "Too many requests", 429,
			"Batch compute failed: Nominal's request limit for this account was reached. Narrow the time range or retry shortly." +
				" All dashboards using this data source share one Nominal account's limits.", 2},
		{"503 overload", 503, "text/plain", "", 503, "Batch compute failed: Nominal is busy. Retry shortly.", 2},
		{"no answer", 0, "", "", 502, "Batch compute failed: ", 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if tc.contentType != "" {
					w.Header().Set("Content-Type", tc.contentType)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			if tc.status == 0 {
				server.Close()
			} else {
				t.Cleanup(server.Close)
			}

			got := queryComputeServer(t, server.URL, 5*time.Second)
			if got.Status != tc.wantStatus || got.ErrorSource != backend.ErrorSourceDownstream {
				t.Errorf("status = %v, source = %v; want %v downstream", got.Status, got.ErrorSource, tc.wantStatus)
			}
			if got.Error == nil || !strings.HasPrefix(got.Error.Error(), tc.wantError) ||
				(tc.status != 0 && got.Error.Error() != tc.wantError) {
				t.Errorf("error = %v, want %q", got.Error, tc.wantError)
			}
			if n := requests.Load(); n != tc.wantRequests {
				t.Errorf("compute requests = %d, want %d", n, tc.wantRequests)
			}
		})
	}
}

// Errors without an HTTP status: a cancel from Grafana is not blamed on Nominal.
func TestNominalErrorResponseWithoutStatus(t *testing.T) {
	for _, tc := range []struct {
		err        error
		wantStatus backend.Status
		wantSource backend.ErrorSource
		wantError  string
	}{
		{context.Canceled, backend.StatusInternal, "", "Batch compute failed: context canceled"},
		{fmt.Errorf("request failed: %w", context.Canceled), backend.StatusInternal, "", "Batch compute failed: request failed: context canceled"},
		{context.DeadlineExceeded, backend.StatusTimeout, backend.ErrorSourceDownstream, "Batch compute failed: context deadline exceeded"},
		{errors.New("connection refused"), backend.StatusBadGateway, backend.ErrorSourceDownstream, "Batch compute failed: connection refused"},
	} {
		got := nominalErrorResponse("Batch compute failed", tc.err, true)
		if got.Status != tc.wantStatus || got.ErrorSource != tc.wantSource || got.Error == nil || got.Error.Error() != tc.wantError {
			t.Errorf("%v: got %v %q %v, want %v %q %q", tc.err, got.Status, got.ErrorSource, got.Error, tc.wantStatus, tc.wantSource, tc.wantError)
		}
	}
}
