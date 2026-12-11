package plugin

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	computev1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/compute/v1"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/uuid"
	"golang.org/x/sync/errgroup"
)

type NominalQueryExecution struct {
	datasource *Datasource
	config     *models.PluginSettings
	fromAlert  bool        // the request came from Grafana Alerting
	nulls      nullability // which value fields are sent nullable
	// computeCalls holds a slot for each compute call of the request in flight, from its send until
	// its result is transformed, so at most maxComputeCallsInFlight responses are held at once.
	computeCalls chan struct{}
}

func newNominalQueryExecution(datasource *Datasource, config *models.PluginSettings) *NominalQueryExecution {
	return &NominalQueryExecution{
		datasource:   datasource,
		config:       config,
		computeCalls: make(chan struct{}, maxComputeCallsInFlight),
	}
}

// Execute owns the Nominal query path after Grafana settings are loaded:
// preparation, planning, batch execution, and response rendering by RefID.
func (e *NominalQueryExecution) Execute(ctx context.Context, queries []backend.DataQuery) *backend.QueryDataResponse {
	response := backend.NewQueryDataResponse()

	allPrepared, failed := e.prepareQueries(ctx, queries)
	maps.Copy(response.Responses, failed)
	var batchable, sqlQueries, eventQueries []preparedQuery
	for _, prepared := range allPrepared {
		switch prepared.Kind {
		case preparedQueryBatchable:
			batchable = append(batchable, prepared)
		case preparedQuerySQL:
			sqlQueries = append(sqlQueries, prepared)
		case preparedQueryEvents:
			eventQueries = append(eventQueries, prepared)
		}
	}

	var sqlResponses map[string]backend.DataResponse
	var wg sync.WaitGroup
	var eventResponses map[string]backend.DataResponse
	wg.Go(func() { sqlResponses = executeConcurrently(ctx, sqlQueries, e.executeSQLQuery) })
	wg.Go(func() { eventResponses = executeConcurrently(ctx, eventQueries, e.executeEventQuery) })
	maps.Copy(response.Responses, e.executeComputeQueries(ctx, batchable))
	wg.Wait()
	maps.Copy(response.Responses, sqlResponses)
	if frameNamesDiffer(response.Responses) {
		for _, sqlResponse := range sqlResponses {
			prefixSeriesNames(sqlResponse.Frames)
		}
	}
	maps.Copy(response.Responses, eventResponses)

	return response
}

// frameNamesDiffer reports whether responses hold frames with different names. SQL frames are named
// by query, so this is when they come from more than one query. Like Grafana, it leaves out frames
// without fields, such as the one for a query that returned no rows.
func frameNamesDiffer(responses map[string]backend.DataResponse) bool {
	names := make(map[string]struct{})
	for _, response := range responses {
		for _, frame := range response.Frames {
			if len(frame.Fields) > 0 {
				names[frame.Name] = struct{}{}
			}
		}
	}
	return len(names) > 1
}

// maxConcurrentRequests caps SQL queries and event searches independently
// within each Grafana QueryData request.
const maxConcurrentRequests = 8

// executeConcurrently runs run for each query, at most maxConcurrentRequests at a time, and
// returns the responses by RefID.
func executeConcurrently(ctx context.Context, queries []preparedQuery, run func(context.Context, preparedQuery) backend.DataResponse) map[string]backend.DataResponse {
	results := make([]backend.DataResponse, len(queries))
	var g errgroup.Group
	g.SetLimit(maxConcurrentRequests)
	for i, query := range queries {
		g.Go(func() error {
			results[i] = run(ctx, query)
			return nil
		})
	}
	_ = g.Wait()
	responses := make(map[string]backend.DataResponse, len(queries))
	for i, query := range queries {
		responses[query.Query.RefID] = results[i]
	}
	return responses
}

// executeComputeQueries runs the compute queries. When compute rejects queries sent with their saved
// channel type for that type, it looks up their types together, and runs the queries whose type
// differs once more in one batch.
func (e *NominalQueryExecution) executeComputeQueries(ctx context.Context, prepared []preparedQuery) map[string]backend.DataResponse {
	results := e.executePreparedBatches(ctx, prepared)
	var rejected []preparedQuery
	var keys []channelKey
	for _, p := range prepared {
		if p.unchecked != nil && isWrongChannelType(results[p.Query.RefID]) {
			rejected = append(rejected, *p.unchecked)
			keys = append(keys, p.Model.channelKey())
		}
	}
	if len(rejected) == 0 {
		return results
	}
	// A failure cached by the lookup before the first run must not keep these channels unchecked.
	types := e.datasource.nominalCatalog.ChannelTypes(ctx, e.config, keys, true)
	var retry []preparedQuery
	for _, p := range rejected {
		saved, actual := p.Model.ChannelDataType, types[p.Model.channelKey()]
		if actual == "" || actual == cmp.Or(saved, ChannelDataTypeNumeric) {
			continue
		}
		results[p.Query.RefID] = wrongChannelTypeResponse(p.Model.Channel, saved, actual)
		if !supportedChannelDataType(actual) {
			continue
		}
		p.Model.ChannelDataType = actual
		finished, response := finishComputeQuery(p, saved)
		if response != nil {
			results[p.Query.RefID] = *response
			continue
		}
		retry = append(retry, finished)
	}
	for refID, response := range e.executePreparedBatches(ctx, retry) {
		if !isWrongChannelType(response) {
			results[refID] = response
		}
	}
	return results
}

// isWrongChannelType reports whether compute rejected the query for its channel type.
func isWrongChannelType(response backend.DataResponse) bool {
	return response.Error != nil && strings.Contains(response.Error.Error(), "ChannelHasWrongType")
}

type queryBatch struct {
	queries []backend.DataQuery
	models  []NominalQueryModel
}

func (b *queryBatch) add(prepared preparedQuery) {
	b.queries = append(b.queries, prepared.Query)
	b.models = append(b.models, prepared.Model)
}

// byRefID keys responses, which are in the order of queries, by RefID.
func byRefID(queries []backend.DataQuery, responses []backend.DataResponse) map[string]backend.DataResponse {
	results := make(map[string]backend.DataResponse, len(queries))
	for i, q := range queries {
		results[q.RefID] = responses[i]
	}
	return results
}

func (e *NominalQueryExecution) executePreparedBatches(ctx context.Context, prepared []preparedQuery) map[string]backend.DataResponse {
	if len(prepared) == 0 {
		return nil
	}

	logBatch, isolated, otherBatch := partitionPreparedQueries(prepared)
	// Every compute query but a log query needs the gRPC compute service.
	var unavailable []backend.DataQuery
	if e.datasource.computeGRPC == nil {
		unavailable = append(otherBatch.queries, queriesOf(isolated)...)
		isolated, otherBatch = nil, queryBatch{}
	}
	var logResults, isolatedResults map[string]backend.DataResponse
	var wg sync.WaitGroup
	wg.Go(func() { logResults = e.fetchLogPages(ctx, logBatch) })
	wg.Go(func() { isolatedResults = executeConcurrently(ctx, isolated, e.executeIsolated) })
	results := byRefID(otherBatch.queries, e.executeBatchQuery(ctx, otherBatch))
	wg.Wait()
	maps.Copy(results, logResults)
	maps.Copy(results, isolatedResults)
	for _, q := range unavailable {
		results[q.RefID] = backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream,
			"Compute queries are unavailable: "+e.datasource.grpcErr.Error())
	}
	for _, p := range prepared {
		noteSkippedAdHoc(results[p.Query.RefID], p.Model)
	}
	return results
}

// executeIsolated runs a whole array or split query, whose response can be very large, in its own
// compute call after checking its size, so it fails alone.
func (e *NominalQueryExecution) executeIsolated(ctx context.Context, p preparedQuery) backend.DataResponse {
	check := e.checkSplitSize
	if p.Model.wholeArray() {
		check = e.checkArrayLength
	}
	if response := check(ctx, p); response != nil {
		return *response
	}
	var batch queryBatch
	batch.add(p)
	return e.executeBatchQuery(ctx, batch)[0]
}

func queriesOf(prepared []preparedQuery) []backend.DataQuery {
	queries := make([]backend.DataQuery, len(prepared))
	for i, p := range prepared {
		queries[i] = p.Query
	}
	return queries
}

// fetchLogPages fetches log pages. Ad hoc filters reach every panel, so a key from another panel's series
// could empty a log panel. Every page leaves out the filters on args the frontend remembers as
// missing. A first page whose ad hoc filters need an arg also checks, in the same batch, whether any
// line in its range has that arg, and when the checks find a different set missing, runs again
// without the filters on those args. Those filters get a notice, and the frame lists their args so
// the frontend leaves them out of the session's scroll pages and of the next refresh.
func (e *NominalQueryExecution) fetchLogPages(ctx context.Context, batch queryBatch) map[string]backend.DataResponse {
	if len(batch.queries) == 0 {
		return nil
	}
	type probe struct {
		query int
		key   string
	}
	var probes []probe
	sent := queryBatch{queries: slices.Clone(batch.queries), models: slices.Clone(batch.models)}
	for i, qm := range batch.models {
		sent.models[i] = withoutArgFilters(qm, qm.SkipAdHocArgs)
		if qm.ScrollPage {
			continue
		}
		for _, key := range requiredArgs(qm.AdHocFilters) {
			check := qm
			check.TagFilters, check.LogSearch, check.logPageSize = nil, "", 1
			check.AdHocFilters = []TagFilter{{Key: key, Operator: tagOpRegex, Values: []string{".*"}}}
			sent.add(preparedQuery{Query: batch.queries[i], Model: check})
			probes = append(probes, probe{query: i, key: key})
		}
	}
	results := e.executeBatchQuery(ctx, sent)
	missing := make(map[int][]string)
	for k, p := range probes {
		check := results[len(batch.queries)+k]
		if check.Error == nil && !hasRows(check.Frames) {
			missing[p.query] = append(missing[p.query], p.key)
		}
	}
	var retry queryBatch
	var retryOf []int
	for i, qm := range batch.models {
		page := results[i]
		if qm.ScrollPage || page.Error != nil {
			continue
		}
		keys := missing[i]
		dropped := slices.DeleteFunc(requiredArgs(qm.AdHocFilters), func(key string) bool { return !slices.Contains(qm.SkipAdHocArgs, key) })
		if slices.Equal(dropped, keys) {
			markLeftOut(page.Frames, qm, keys)
			continue
		}
		model := withoutArgFilters(qm, keys)
		retry.add(preparedQuery{Query: batch.queries[i], Model: model})
		retryOf = append(retryOf, i)
	}
	if len(retry.queries) > 0 {
		for j, response := range e.executeBatchQuery(ctx, retry) {
			markLeftOut(response.Frames, batch.models[retryOf[j]], missing[retryOf[j]])
			results[retryOf[j]] = response
		}
	}
	return byRefID(batch.queries, results)
}

// markLeftOut adds the notice for the ad hoc filters of qm that need one of keys, and lists keys in
// the frame's metadata.
func markLeftOut(frames data.Frames, qm NominalQueryModel, keys []string) {
	if len(keys) == 0 || len(frames) == 0 || frames[0].Meta == nil {
		return
	}
	var left []string
	for _, row := range qm.AdHocFilters {
		if needsArg(row) && slices.Contains(keys, row.Key) {
			left = append(left, formatTagFilter(row))
		}
	}
	text := fmt.Sprintf("Ad hoc filter %s is not applied here: no log line in the time range has the arg %s.", left[0], keys[0])
	if len(keys) > 1 || len(left) > 1 {
		text = fmt.Sprintf("Ad hoc filters %s are not applied here: no log line in the time range has the args %s.",
			strings.Join(left, "; "), strings.Join(keys, ", "))
	}
	frames[0].AppendNotices(data.Notice{Severity: data.NoticeSeverityInfo, Text: text})
	frames[0].Meta.Custom = map[string]any{"missingAdHocArgs": keys}
}

// noteSkippedAdHoc adds a notice for each ad hoc row the query left out.
func noteSkippedAdHoc(response backend.DataResponse, qm NominalQueryModel) {
	if response.Error != nil || len(response.Frames) == 0 || qm.ScrollPage || len(qm.skippedAdHoc) == 0 {
		return
	}
	response.Frames[0].AppendNotices(qm.skippedAdHoc...)
}

// withoutArgFilters drops the ad hoc rows that need one of keys.
func withoutArgFilters(qm NominalQueryModel, keys []string) NominalQueryModel {
	qm.AdHocFilters = slices.DeleteFunc(slices.Clone(qm.AdHocFilters), func(row TagFilter) bool {
		return needsArg(row) && slices.Contains(keys, row.Key)
	})
	return qm
}

// needsArg reports whether a log row keeps only lines that have its arg.
func needsArg(row TagFilter) bool {
	return row.Operator == tagOpIn || row.Operator == tagOpRegex
}

// requiredArgs returns the distinct args the rows need, in order.
func requiredArgs(rows []TagFilter) []string {
	var keys []string
	for _, row := range rows {
		if needsArg(row) && !slices.Contains(keys, row.Key) {
			keys = append(keys, row.Key)
		}
	}
	return keys
}

func hasRows(frames data.Frames) bool {
	return slices.ContainsFunc(frames, func(f *data.Frame) bool { return f.Rows() > 0 })
}

// checkArrayLength fails a whole-array query whose channel's latest array in the range is longer
// than maxArrayElements, before the query reads every bucket. A range without a value runs.
func (e *NominalQueryExecution) checkArrayLength(ctx context.Context, p preparedQuery) *backend.DataResponse {
	length, err := e.datasource.latestArrayLength(ctx, e.config, p.Model, p.Query.TimeRange)
	if err != nil {
		logErrorWithConjureFields("Array length check failed", err, "channel", p.Model.Channel)
		response := nominalErrorResponse("Compute failed", err, !e.config.UsesOAuth())
		return &response
	}
	if length == nil || *length <= maxArrayElements {
		return nil
	}
	response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, fmt.Sprintf(
		"All mode supports arrays of up to %d elements. The latest value of `%s` has %d. Use Index to read specific elements.",
		maxArrayElements, p.Model.Channel, *length))
	return &response
}

func partitionPreparedQueries(prepared []preparedQuery) (logBatch queryBatch, isolated []preparedQuery, otherBatch queryBatch) {
	for _, query := range prepared {
		switch {
		case query.Model.ChannelDataType == ChannelDataTypeLog:
			logBatch.add(query)
		case query.Model.wholeArray() || len(query.Model.SplitByTags) > 0:
			isolated = append(isolated, query)
		default:
			otherBatch.add(query)
		}
	}
	return logBatch, isolated, otherBatch
}

// executeBatchQuery runs the batch in chunks of maxBatchComputeSubrequests, maxComputeCallsInFlight
// at a time, and returns the responses in the order of its queries.
func (e *NominalQueryExecution) executeBatchQuery(ctx context.Context, batch queryBatch) []backend.DataResponse {
	results := make([]backend.DataResponse, len(batch.queries))
	if len(batch.queries) != len(batch.models) {
		for i := range batch.queries {
			results[i] = backend.ErrDataResponse(backend.StatusInternal, "Batch query internal error: query/model count mismatch")
		}
		return results
	}
	var g errgroup.Group
	g.SetLimit(maxComputeCallsInFlight)
	for chunkStart := 0; chunkStart < len(batch.queries); chunkStart += maxBatchComputeSubrequests {
		chunkEnd := min(chunkStart+maxBatchComputeSubrequests, len(batch.queries))
		g.Go(func() error {
			e.executeChunk(ctx, batch, chunkStart, results[chunkStart:chunkEnd])
			return nil
		})
	}
	_ = g.Wait()
	return results
}

// executeChunk runs the queries of batch from chunkStart in one compute call and puts their
// responses in results.
func (e *NominalQueryExecution) executeChunk(ctx context.Context, batch queryBatch, chunkStart int, results []backend.DataResponse) {
	set := make([]bool, len(results))
	put := func(i int, response backend.DataResponse) {
		results[i], set[i] = response, true
	}
	// A panic leaves the responses already put, and gives the rest of the chunk the error.
	var panicked backend.DataResponse
	defer func() {
		if panicked.Error != nil {
			for i := range results {
				if !set[i] {
					results[i] = panicked
				}
			}
		}
	}()
	defer recoverQuery(ctx, "Batch query", &panicked)

	chunkEnd := chunkStart + len(results)
	if ctx.Err() != nil {
		// The caller is gone; stop minting requestIDs for work that would
		// only fail client-side and enqueue kills the server never saw.
		errResp := nominalErrorResponse("Batch compute cancelled", ctx.Err(), false)
		for i := range results {
			put(i, errResp)
		}
		return
	}

	select {
	case e.computeCalls <- struct{}{}:
		defer func() { <-e.computeCalls }()
	case <-ctx.Done():
		errResp := nominalErrorResponse("Batch compute cancelled", ctx.Err(), false)
		for i := range results {
			put(i, errResp)
		}
		return
	}

	bearerToken := bearertoken.Token(e.config.Secrets.AuthToken)
	chunkQueries := batch.queries[chunkStart:chunkEnd]
	chunkModels := batch.models[chunkStart:chunkEnd]
	// A shared request ID lets one kill cancel the entire chunk.
	requestID := uuid.NewUUID()

	log.DefaultLogger.Debug(
		"Making batch compute API call",
		"chunkStart", chunkStart,
		"chunkEnd", chunkEnd,
		"queryCount", len(chunkModels),
	)

	timeout := e.datasource.computeDeadline()
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	batchResults, err := e.computeChunk(callCtx, bearerToken, chunkQueries, chunkModels, requestID)
	cancel()
	// Kill only when nothing answered: Grafana cancelled the query or the connection dropped.
	if needsKill(ctx, err) {
		ua, _ := userAgentComponentsFromContext(ctx)
		e.datasource.enqueueKill(requestID, killTarget{token: bearerToken, ua: ua})
	}
	if err != nil {
		logErrorWithConjureFields("Batch compute API call failed", err,
			"chunkStart", chunkStart, "chunkEnd", chunkEnd)
		errResp := nominalErrorResponse("Batch compute failed", err, !e.config.UsesOAuth())
		if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			errResp = backend.ErrDataResponseWithSource(backend.StatusTimeout, backend.ErrorSourceDownstream,
				fmt.Sprintf("Compute query timed out after %gs. Narrow the time range.", timeout.Seconds()))
		}
		for i := range results {
			put(i, errResp)
		}
		return
	}

	log.DefaultLogger.Debug(
		"Batch compute successful",
		"chunkStart", chunkStart,
		"chunkEnd", chunkEnd,
		"resultCount", len(batchResults),
	)

	for i := range chunkQueries {
		if i >= len(batchResults) {
			put(i, backend.ErrDataResponse(backend.StatusInternal, "Missing result in batch response"))
			continue
		}
		if err := batchResults[i].err; err != nil {
			put(i, backend.ErrDataResponseWithSource(backend.StatusInternal, backend.ErrorSourcePlugin, "Batch compute failed: "+err.Error()))
			continue
		}
		qm := chunkModels[i]
		response := e.transformBatchResult(batchResults[i].ComputeWithUnitsResult, qm)
		for _, notice := range []string{qm.Points.Notice, qm.defaultIndexNotice()} {
			if notice != "" && len(response.Frames) > 0 {
				response.Frames[0].AppendNotices(data.Notice{Severity: data.NoticeSeverityInfo, Text: notice})
			}
		}
		put(i, response)
	}
}

// chunkResult is one query's compute result, or err when the plugin cannot read it.
type chunkResult struct {
	computeapi.ComputeWithUnitsResult
	err error
}

// computeChunk runs one chunk of queries under requestID: log queries on the Conjure compute service
// and the rest on the gRPC one.
func (e *NominalQueryExecution) computeChunk(ctx context.Context, token bearertoken.Token,
	queries []backend.DataQuery, models []NominalQueryModel, requestID uuid.UUID) ([]chunkResult, error) {
	// Log queries and whole arrays each run in batches of their own.
	if models[0].ChannelDataType == ChannelDataTypeLog || (!models[0].wholeArray() && e.datasource.computeOnConjure()) {
		return e.computeConjureChunk(ctx, token, queries, models, requestID)
	}
	inputs := make([]*computev1.ExecutionInput, len(models))
	for i, qm := range models {
		spec, timeRange := e.computeSpec(qm, queries[i].TimeRange)
		inputs[i] = executionInput(spec, timeRange, requestID)
	}
	outcomes, err := e.datasource.batchComputeGRPC(ctx, token, inputs)
	if !models[0].wholeArray() && e.datasource.fallBackToConjure(ctx, err) {
		return e.computeConjureChunk(ctx, token, queries, models, requestID)
	}
	results := make([]chunkResult, len(outcomes))
	for i, o := range outcomes {
		results[i].ComputeWithUnitsResult, results[i].err = outcomeToConjure(o)
	}
	return results, err
}

func (e *NominalQueryExecution) computeConjureChunk(ctx context.Context, token bearertoken.Token,
	queries []backend.DataQuery, models []NominalQueryModel, requestID uuid.UUID) ([]chunkResult, error) {
	requests := make([]computeapi1.ComputeNodeRequest, len(models))
	for i, qm := range models {
		requests[i] = e.buildComputeRequest(qm, queries[i].TimeRange)
		requests[i].RequestId = &requestID
	}
	resp, err := e.datasource.computeService.BatchComputeWithUnits(ctx, token, computeapi1.BatchComputeWithUnitsRequest{Requests: requests})
	results := make([]chunkResult, len(resp.Results))
	for i, r := range resp.Results {
		results[i].ComputeWithUnitsResult = r
	}
	return results, err
}
