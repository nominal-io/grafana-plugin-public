package plugin

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	runv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/run/v1"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	runCacheTTL = 30 * time.Second
	// runSearchPageSize is one page of runs; a longer list is narrowed with search text.
	runSearchPageSize = 500
	// runSearchMaxRecvSize leaves room for a page of runs that each list many assets.
	runSearchMaxRecvSize = 64 << 20
	runLookupConcurrency = 10
	runBatchSize         = 20
	// maxRunRids bounds one runs-by-rid request: every run a runs() list can offer.
	maxRunRids = runSearchPageSize
)

// runItem is a run as the plugin uses it. EndMs is nil for a run that is still open.
type runItem struct {
	Rid       string   `json:"rid"`
	Title     string   `json:"title"`
	RunNumber int64    `json:"runNumber"`
	StartMs   int64    `json:"startMs"`
	EndMs     *int64   `json:"endMs,omitempty"`
	AssetRids []string `json:"assetRids"`
}

func newRunItem(run *runv1.Run) *runItem {
	item := &runItem{
		Rid:       run.GetRid(),
		Title:     run.GetTitle(),
		RunNumber: run.GetRunNumber(),
		StartMs:   utcMillis(run.GetStartTime()),
		AssetRids: append([]string{}, run.GetAssets()...),
	}
	if run.GetEndTime() != nil {
		item.EndMs = new(utcMillis(run.GetEndTime()))
	}
	return item
}

func (r *runItem) label() string {
	return cmp.Or(r.Title, r.Rid)
}

// clip narrows the range to the run's window so bucket sizes fit the run. It keeps the whole of the
// run's last millisecond, where the run can end later than EndMs says.
func (r *runItem) clip(tr backend.TimeRange) backend.TimeRange {
	if tr.From.UnixMilli() < r.StartMs {
		tr.From = time.UnixMilli(r.StartMs)
	}
	if r.EndMs != nil && tr.To.UnixMilli() > *r.EndMs {
		tr.To = time.UnixMilli(*r.EndMs + 1).Add(-time.Nanosecond)
	}
	return tr
}

func utcMillis(t *runv1.UtcTimestamp) int64 {
	return t.GetSecondsSinceEpoch()*1000 + t.GetOffsetNanoseconds()/int64(time.Millisecond)
}

// fetchRun returns the run, or nil when it does not exist or the caller cannot see it.
// The result is shared through the cache and must not be modified.
func (d *Datasource) fetchRun(ctx context.Context, config *models.PluginSettings, runRid string) (*runItem, error) {
	if d.runService == nil {
		return nil, errNoGRPCService
	}
	return d.runCache.get(ctx, runCacheKey(ctx, config, runRid), func(loadCtx context.Context) (*runItem, error) {
		loadCtx, cancel := grpcContext(loadCtx, config)
		defer cancel()
		resp, err := d.runService.GetRun(loadCtx, &runv1.GetRunRequest{Rid: runRid})
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		return newRunItem(resp.GetRun()), nil
	})
}

func runCacheKey(ctx context.Context, config *models.PluginSettings, runRid string) string {
	return oauthCacheKey(ctx, config.UsesOAuth(), config.Secrets.AuthToken, runRid)
}

// runsByRid resolves runs by RID in the order given and leaves out runs that do not exist.
func (d *Datasource) runsByRid(ctx context.Context, config *models.PluginSettings, req ridsRequest) ([]runItem, error) {
	if d.runService == nil {
		return nil, errNoGRPCService
	}
	var uncached []string
	for _, runRid := range req.Rids {
		if _, hit := d.runCache.lookup(runCacheKey(ctx, config, runRid)); !hit && !slices.Contains(uncached, runRid) {
			uncached = append(uncached, runRid)
		}
	}
	d.cacheRunBatches(ctx, config, uncached)
	// The runs of a failed batch are still uncached, so fetchRun looks them up one at a time.
	runs := make([]*runItem, len(req.Rids))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(runLookupConcurrency)
	for i, runRid := range req.Rids {
		group.Go(func() (err error) {
			runs[i], err = d.fetchRun(groupCtx, config, runRid)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	items := make([]runItem, 0, len(runs))
	for _, run := range runs {
		if run != nil {
			items = append(items, *run)
		}
	}
	return items, nil
}

// cacheRunBatches looks up runRids in batches of runBatchSize, runLookupConcurrency batches at a time.
func (d *Datasource) cacheRunBatches(ctx context.Context, config *models.PluginSettings, runRids []string) {
	var batches errgroup.Group
	batches.SetLimit(runLookupConcurrency)
	for batch := range slices.Chunk(runRids, runBatchSize) {
		batches.Go(func() error {
			d.cacheRuns(ctx, config, batch)
			return nil
		})
	}
	_ = batches.Wait()
}

// cacheRuns looks up a batch of runs in one call and caches each one, nil for a run the response
// leaves out. GetRuns fails the whole batch when any run is missing or hidden, so a failed batch
// caches nothing and its runs are left for single lookups.
func (d *Datasource) cacheRuns(ctx context.Context, config *models.PluginSettings, runRids []string) {
	ctx, cancel := grpcContext(ctx, config)
	defer cancel()
	resp, err := d.runService.GetRuns(ctx, &runv1.GetRunsRequest{Rids: runRids}, grpc.MaxCallRecvMsgSize(runSearchMaxRecvSize))
	if err != nil {
		return
	}
	for _, runRid := range runRids {
		var item *runItem
		if run := resp.GetRuns()[runRid]; run != nil {
			item = newRunItem(run)
		}
		d.runCache.store(runCacheKey(ctx, config, runRid), item, nil)
	}
}

// runsRequest is the body of the runs route.
type runsRequest struct {
	AssetRids  []string `json:"assetRids"`
	SearchText string   `json:"searchText"`
}

// searchRuns returns the most recently started runs, filtered to runs of any of assetRids and to
// the search text when given. It does not page: the first runSearchPageSize runs are returned.
func (d *Datasource) searchRuns(ctx context.Context, config *models.PluginSettings, search runsRequest) ([]runItem, error) {
	if d.runService == nil {
		return nil, errNoGRPCService
	}
	var queries []*runv1.SearchQuery
	if len(search.AssetRids) > 0 {
		queries = append(queries, &runv1.SearchQuery{Query: &runv1.SearchQuery_Assets{Assets: &runv1.AssetsFilter{Assets: search.AssetRids}}})
	}
	if searchText := strings.TrimSpace(search.SearchText); searchText != "" {
		queries = append(queries, &runv1.SearchQuery{Query: &runv1.SearchQuery_SearchText{SearchText: searchText}})
	}
	if config.WorkspaceRid != "" {
		queries = append(queries, &runv1.SearchQuery{Query: &runv1.SearchQuery_Workspace{Workspace: config.WorkspaceRid}})
	}
	req := &runv1.SearchRunsRequest{
		Sort:     &runv1.SortOptions{IsDescending: true, SortKey: &runv1.SortKey{SortKey: &runv1.SortKey_Field{Field: runv1.SortField_START_TIME}}},
		PageSize: runSearchPageSize,
		Query:    &runv1.SearchQuery{Query: &runv1.SearchQuery_AllOf{AllOf: &runv1.SearchQueryList{Queries: queries}}},
	}
	ctx, cancel := grpcContext(ctx, config)
	defer cancel()
	resp, err := d.runService.SearchRuns(ctx, req, grpc.MaxCallRecvMsgSize(runSearchMaxRecvSize))
	if err != nil {
		return nil, err
	}
	items := make([]runItem, 0, len(resp.GetResults()))
	for _, run := range resp.GetResults() {
		item := newRunItem(run)
		d.runCache.store(runCacheKey(ctx, config, item.Rid), item, nil)
		items = append(items, *item)
	}
	return items, nil
}
