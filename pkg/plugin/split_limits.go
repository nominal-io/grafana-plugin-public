package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/io/nominal/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	tagapi "github.com/nominal-io/nominal-api-go/scout/tag/api"
	"github.com/palantir/pkg/bearertoken"
	"golang.org/x/sync/errgroup"
)

// Measured, a numeric bucket of a split response costs at most about 10.7 bytes, so the budgets keep
// a split query's response to about 20 MB on a dashboard, which shows at most maxSplitSeries, and
// about 40 MB on an alert rule, which gets every series.
const (
	maxDashboardSplitValues = 2_000_000
	maxAlertSplitValues     = 4_000_000
)

// Measured, an LTTB point of a split costs 16 to 21 bytes, about twice a numeric bucket, and a string
// bucket up to about 62 bytes with 12 states in a bucket.
const (
	lttbSplitWeight   = 2
	stringSplitWeight = 8
)

// maxSplitGroups is the most groups a split query may return whatever its points. Counting that many
// tag values takes 10 pages, about a second.
const maxSplitGroups = 10_000

// splitCombinationPages is the most pages of tag sets read to count combinations, about a second.
const splitCombinationPages = maxSplitGroups / tagSearchPageSize

// splitCountRounding is what the counted range is widened to, so refreshes of a moving range share
// a count.
const splitCountRounding = 5 * time.Minute

// splitGroupBudget is the most groups qm's split may return within budget values: each group
// returns one value per point and aggregation, with LTTB points and string buckets weighted.
func splitGroupBudget(qm NominalQueryModel, budget int) int {
	return min(maxSplitGroups, budget/(qm.Points.Count*splitWeight(qm)))
}

// splitWeight is what one point of each group counts as.
func splitWeight(qm NominalQueryModel) int {
	switch {
	case qm.valueType() == ChannelDataTypeString:
		return stringSplitWeight
	case slices.Contains(qm.Aggregations, AggLTTB):
		return lttbSplitWeight
	}
	return len(qm.Aggregations)
}

// checkSplitSize fails a split query that would return more groups than its budget allows, before
// it runs. When the groups cannot be counted, the query fails with that error.
func (e *NominalQueryExecution) checkSplitSize(ctx context.Context, p preparedQuery) *backend.DataResponse {
	qm := p.Model
	keys := uniqueStrings(qm.SplitByTags)
	budget := maxDashboardSplitValues
	if e.fromAlert {
		budget = maxAlertSplitValues
	}
	limit := splitGroupBudget(qm, budget)
	groups, err := e.datasource.splitGroupCount(ctx, e.config, qm, keys, limit)
	if err != nil {
		logErrorWithConjureFields("Split tag value count failed", err, "channel", qm.Channel)
		response := nominalErrorResponse("Tag search failed", err, !e.config.UsesOAuth())
		return &response
	}
	if groups <= limit {
		return nil
	}
	log.DefaultLogger.FromContext(ctx).Info("Split query over its size budget",
		"datasourceUid", e.datasource.settings.UID, "channel", qm.Channel, "splitKeys", keys,
		"groups", groups, "groupLimit", limit, "aggregations", len(qm.Aggregations), "buckets", qm.Points.Count,
		"estimatedValues", groups*qm.Points.Count*splitWeight(qm), "budget", budget, "fromAlert", e.fromAlert)

	what := "tag values"
	if len(keys) > 1 {
		what = "tag combinations"
	}
	split := fmt.Sprintf("Split by `%s` has more than %d %s", strings.Join(keys, "`, `"), limit, what)
	if limit == maxSplitGroups {
		// Fewer points or aggregations would not raise the cap.
		response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream,
			split+", the most one query can split into. Add tag filters.")
		return &response
	}
	across, fewerAggs := "", ""
	if splitWeight(qm) == len(qm.Aggregations) && len(qm.Aggregations) > 1 {
		across, fewerAggs = fmt.Sprintf(" across %d aggregations", len(qm.Aggregations)), "use fewer aggregations, "
	}
	where := ""
	if e.fromAlert {
		where = " in the rule query's Options"
	}
	response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, fmt.Sprintf(
		"%s, too many to read at %d points each%s. Add tag filters, %sor lower Max data points%s.",
		split, qm.Points.Count, across, fewerAggs, where))
	return &response
}

// splitCountRange is the range a split's groups are counted over: the range the query reads,
// widened to whole buckets as Compute is asked for them, then out to splitCountRounding. A run source
// can count a few series near the run's edges that Compute leaves out, which only over-counts.
func splitCountRange(qm NominalQueryModel) (from, to time.Time) {
	r := qm.Range
	if !slices.Contains(qm.Aggregations, AggLTTB) {
		if aligned, ok := alignedBucketRange(qm.Range, qm.Points.Count); ok {
			r = aligned
		}
	}
	from, to = r.From.Truncate(splitCountRounding), r.To.Truncate(splitCountRounding)
	if to.Before(r.To) {
		to = to.Add(splitCountRounding)
	}
	return from, to
}

// splitGroupCount bounds the groups qm's split by keys returns, up to limit + 1 for more than limit:
// for one key its value count, for several the smaller of the product of the value counts and the
// number of the channel's tag sets that carry every key. A count of 0, as for sources tag search
// does not index, lets the query run. It is cached per channel, source, filters, keys, counted
// range and limit, and per user in sign-in mode. Failures are not cached.
func (d *Datasource) splitGroupCount(ctx context.Context, config *models.PluginSettings, qm NominalQueryModel, keys []string, limit int) (int, error) {
	from, to := splitCountRange(qm)
	// The fields are strings, numbers and filter rows, which always marshal.
	scope, _ := json.Marshal([]any{qm.Channel, qm.DatasetRid, qm.AssetRid, qm.RunRid, qm.DataScopeName, qm.computeTagFilters(),
		keys, from.UnixMilli(), to.UnixMilli(), limit})
	cacheKey := oauthCacheKey(ctx, config.UsesOAuth(), config.Secrets.AuthToken, string(scope))
	return d.splitGroupCounts.get(ctx, cacheKey, func(loadCtx context.Context) (int, error) {
		token := bearertoken.Token(config.Secrets.AuthToken)
		dataset := buildDataset(qm)
		filters := tagSearchFilters(qm.Channel, from, to)
		counts := make([]int, len(keys))
		var g errgroup.Group
		for i, key := range keys {
			g.Go(func() (err error) {
				counts[i], err = recoverLoad(loadCtx, func(context.Context) (int, error) {
					found := map[string]struct{}{}
					more, err := readTagBatch(tagValuesFetch(loadCtx, d.tagSearchService, token, key, filters, map[string]computeapi1.Dataset{"0": dataset}),
						[]string{"0"}, found, limit)
					// Values left unread once limit are found put the key over the limit.
					if more {
						return limit + 1, err
					}
					return min(len(found), limit+1), err
				})
				return err
			})
		}
		if err := g.Wait(); err != nil {
			return 0, err
		}
		product := 1
		for _, c := range counts {
			product = min(product*c, limit+1)
		}
		if len(keys) == 1 || product <= limit {
			return product, nil
		}
		combinations, err := d.splitCombinations(loadCtx, token, dataset, qm.Channel, keys, limit+1)
		return min(product, combinations), err
	})
}

// splitCombinations counts the distinct values of keys among the channel's tag sets in dataset that
// carry every key, up to limit. Tag sets are not limited to a time range. Past splitCombinationPages
// it returns limit.
func (d *Datasource) splitCombinations(ctx context.Context, token bearertoken.Token, dataset computeapi1.Dataset, channel string, keys []string, limit int) (int, error) {
	seen := map[string]struct{}{}
	req := tagapi.GetFullTagsForChannelRequest{Scope: dataset, Channel: api.Channel(channel), PageSize: new(tagSearchPageSize)}
	for page := 0; len(seen) < limit; page++ {
		if page == splitCombinationPages {
			return limit, nil
		}
		resp, err := d.tagSearchService.GetFullTagsForChannel(ctx, token, req)
		if err != nil {
			return 0, err
		}
		for _, set := range resp.Results {
			values := make([]string, len(keys))
			complete := true
			for i, key := range keys {
				v, ok := set.Tags[api.TagName(key)]
				values[i], complete = string(v), complete && ok
			}
			if complete {
				// The values are strings, which always marshal.
				combination, _ := json.Marshal(values)
				seen[string(combination)] = struct{}{}
			}
		}
		if resp.NextPageToken == nil || len(resp.Results) == 0 {
			break
		}
		req.PageToken = resp.NextPageToken
	}
	return min(len(seen), limit), nil
}
