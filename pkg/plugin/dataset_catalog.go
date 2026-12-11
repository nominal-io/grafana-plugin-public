package plugin

import (
	"context"
	"errors"
	"strings"

	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	datasetsv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/datasets/v1"
	"github.com/palantir/pkg/bearertoken"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultDatasetSearchResults = 50
	maxDatasetSearchResults     = 1000
	// datasetPageSize keeps a page of full dataset records, descriptions included, under gRPC's
	// default 4 MiB message limit.
	datasetPageSize = 250
	// maxDatasetSearchPages bounds the page requests of one search, since a page can come back short
	// or empty while more remain.
	maxDatasetSearchPages = 20
)

// The SQL, dataset and run services share one gRPC connection, which needs an https base URL, or an
// http one on a loopback IP address.
var (
	errNoSQLService  = errors.New("SQL queries need an https Nominal API base URL, or an http one on 127.0.0.1 when Nominal runs on the same machine (e.g. Nominal Desktop)")
	errNoGRPCService = status.Error(codes.FailedPrecondition, "Datasets and runs need an https Nominal API base URL, or an http one on 127.0.0.1 when Nominal runs on the same machine (e.g. Nominal Desktop)")
)

type datasetItem struct {
	Rid     string `json:"rid"`
	Name    string `json:"name"`
	StartMs *int64 `json:"startMs,omitempty"`
	EndMs   *int64 `json:"endMs,omitempty"`
}

// datasetSearchResponse is the datasets route body. Truncated reports that more datasets may match
// than were returned. Partial reports that a page failed after earlier pages succeeded, so the
// list stopped early.
type datasetSearchResponse struct {
	Datasets  []datasetItem `json:"datasets"`
	Truncated bool          `json:"truncated"`
	Partial   bool          `json:"partial"`
}

// grpcContext bounds a gRPC call like the other resource routes and attaches the caller's token.
func grpcContext(ctx context.Context, config *models.PluginSettings) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(ctx, resourceRequestTimeout)
	return withBearerToken(ctx, bearertoken.Token(config.Secrets.AuthToken)), cancel
}

// searchDatasets returns up to maxResults non-archived datasets, most recently ingested first. A
// maxResults of zero or less means the default; values above 1000 are capped. A page that fails
// after earlier pages succeeded ends the search with what was collected.
func (d *Datasource) searchDatasets(ctx context.Context, config *models.PluginSettings, search assetsVariableRequest) (datasetSearchResponse, error) {
	if d.datasetService == nil {
		return datasetSearchResponse{}, errNoGRPCService
	}
	maxResults := search.MaxResults
	if maxResults <= 0 {
		maxResults = defaultDatasetSearchResults
	}
	maxResults = min(maxResults, maxDatasetSearchResults)

	queries := []*datasetsv1.DatasetQuery{{Query: &datasetsv1.DatasetQuery_IsArchived{IsArchived: false}}}
	if searchText := strings.TrimSpace(search.SearchText); searchText != "" {
		queries = append(queries, &datasetsv1.DatasetQuery{Query: &datasetsv1.DatasetQuery_SearchText{SearchText: searchText}})
	}
	if config.WorkspaceRid != "" {
		queries = append(queries, &datasetsv1.DatasetQuery{Query: &datasetsv1.DatasetQuery_WorkspaceRid{WorkspaceRid: config.WorkspaceRid}})
	}
	ctx, cancel := grpcContext(ctx, config)
	defer cancel()
	req := &datasetsv1.SearchDatasetsRequest{
		Query:    &datasetsv1.DatasetQuery{Query: &datasetsv1.DatasetQuery_And{And: &datasetsv1.DatasetQueryList{Queries: queries}}},
		PageSize: new(int32(min(maxResults, datasetPageSize))),
		Sort:     &datasetsv1.DatasetSort{Field: datasetsv1.DatasetSortField_DATASET_SORT_FIELD_LAST_INGESTED_AT, Descending: true},
	}
	var datasets []*datasetsv1.Dataset
	failed := false
	for range maxDatasetSearchPages {
		resp, err := d.datasetService.SearchDatasets(ctx, req)
		if err != nil {
			// A cancelled search has no reader, so it returns the error instead of partial results.
			if len(datasets) == 0 || errors.Is(ctx.Err(), context.Canceled) {
				return datasetSearchResponse{}, err
			}
			log.DefaultLogger.FromContext(ctx).Warn("Dataset search stopped at a failed page", "error", err)
			failed = true
			break
		}
		datasets = append(datasets, resp.GetDatasets()...)
		if req.PageToken = resp.GetNextPageToken(); req.PageToken == "" || len(datasets) >= maxResults {
			break
		}
	}
	return datasetSearchResponse{
		Datasets:  datasetItems(datasets[:min(len(datasets), maxResults)]),
		Truncated: failed || len(datasets) > maxResults || req.PageToken != "",
		Partial:   failed,
	}, nil
}

// datasetsByRid resolves datasets by RID. The API leaves out RIDs it does not know.
func (d *Datasource) datasetsByRid(ctx context.Context, config *models.PluginSettings, req ridsRequest) ([]datasetItem, error) {
	if d.datasetService == nil {
		return nil, errNoGRPCService
	}
	ctx, cancel := grpcContext(ctx, config)
	defer cancel()
	resp, err := d.datasetService.BatchGetDatasets(ctx, &datasetsv1.BatchGetDatasetsRequest{DatasetRids: req.Rids})
	if err != nil {
		return nil, err
	}
	return datasetItems(resp.GetDatasets()), nil
}

func datasetItems(datasets []*datasetsv1.Dataset) []datasetItem {
	items := make([]datasetItem, 0, len(datasets))
	for _, dataset := range datasets {
		item := datasetItem{Rid: dataset.GetRid(), Name: dataset.GetName()}
		if bounds := dataset.GetBounds(); bounds.GetTimeBase() == datasetsv1.TimeBase_TIME_BASE_ABSOLUTE && bounds.GetStart() != nil && bounds.GetEnd() != nil {
			item.StartMs = new(bounds.GetStart().AsTime().UnixMilli())
			item.EndMs = new(bounds.GetEnd().AsTime().UnixMilli())
		}
		items = append(items, item)
	}
	return items
}
