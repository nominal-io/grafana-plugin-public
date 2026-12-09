package plugin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	conjurehttpclient "github.com/palantir/conjure-go-runtime/v2/conjure-go-client/httpclient"
)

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
	client, err := newConjureClient(server.URL, conjurehttpclient.WithHTTPTimeout(2*timeout))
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
		JSON:  mustMarshal(NominalQueryModel{AssetRid: "ri.scout.main.asset.1", Channel: "temp1", DataScopeName: "ds1"}),
		TimeRange: backend.TimeRange{
			From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
			To:   time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
		},
	}}
	resp, err := ds.QueryData(context.Background(), newQueryRequest(queries))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := resp.Responses["A"]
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
