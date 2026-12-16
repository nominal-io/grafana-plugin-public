package plugin

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"github.com/grafana/grafana-plugin-sdk-go/data/sqlutil"
	rids "github.com/nominal-io/nominal-api-go/scout/rids/api"
	"github.com/palantir/pkg/rid"
	"google.golang.org/grpc/status"
)

// NominalQueryModel represents a query to the Nominal API
type NominalQueryModel struct {
	// A query reads from a dataset, or from an asset or a run, not both. A run narrows its asset to
	// the run's window; a run alone stands for the asset it has.
	DatasetRid      string `json:"datasetRid"`
	AssetRid        string `json:"assetRid"`
	RunRid          string `json:"runRid,omitempty"`
	Channel         string `json:"channel"`
	DataScopeName   string `json:"dataScopeName"`
	ChannelDataType string `json:"channelDataType"`
	// TemplateSources holds each templated RID field's text before interpolation so errors can name the variable.
	TemplateSources templateSources `json:"templateSources"`

	// Event annotation filters. Empty EventTypes and EventLabels match all events.
	AssetRids   []string `json:"assetRids,omitempty"`
	EventTypes  []string `json:"eventTypes,omitempty"`
	EventLabels []string `json:"eventLabels,omitempty"`

	// Bucket aggregations, or LTTB alone. Empty means MEAN. Numeric channels only.
	Aggregations         []string `json:"aggregations,omitempty"`
	ExplicitAggregations bool     `json:"-"` // true when aggregations were set by the frontend (not defaulted)

	// TagFilters narrow the series to those whose tags match every row.
	TagFilters []TagFilter `json:"tagFilters,omitempty"`
	// AdHocFilters are the dashboard's ad hoc filters, kept apart from TagFilters so a log query can
	// leave out one whose arg no line has.
	AdHocFilters []TagFilter `json:"adHocFilters,omitempty"`
	// SkipAdHocArgs are the args the first page of a scroll session found no line with. The session's
	// scroll pages leave out the ad hoc rows that need them.
	SkipAdHocArgs []string `json:"skipAdHocArgs,omitempty"`

	// SplitByTags returns one series per combination of these tag values. Ignored for log channels.
	SplitByTags []string `json:"splitByTags,omitempty"`

	// LogSearch keeps the log lines whose message matches. LogSearchMode is "contains"
	// (the default, case-insensitive) or "regex". Log channels only.
	LogSearch     string `json:"logSearch,omitempty"`
	LogSearchMode string `json:"logSearchMode,omitempty"`

	// Query parameters
	QueryType string `json:"queryType"`

	// Template variables support
	TemplateVariables map[string]interface{} `json:"templateVariables,omitempty"`

	// Legacy support
	QueryText string  `json:"queryText"`
	Constant  float64 `json:"constant"`

	// ScrollID names the line a Logs scroll page should continue from; the frontend sets it.
	// ScrollNewer marks a page that reads newer lines.
	ScrollID    string `json:"scrollId,omitempty"`
	ScrollNewer bool   `json:"scrollNewer,omitempty"`
	// ScrollPage marks every page that continues a scroll session, with or without a line to continue from.
	ScrollPage bool `json:"scrollPage,omitempty"`

	// ChannelUnit is runtime-only: the unit the compute result reports.
	ChannelUnit string `json:"-"`

	// Points is runtime-only, set by resolvePointBudget.
	Points pointBudget `json:"-"`

	// Range is runtime-only: the query's time range.
	Range backend.TimeRange `json:"-"`

	// Run is runtime-only: the run RunRid names, set by resolveRun. It is shared with the run cache.
	Run *runItem `json:"-"`

	// logPageSize is runtime-only: the lines a log page holds when not the default.
	logPageSize int
	// skippedAdHoc is runtime-only: a notice for each ad hoc row the query cannot use.
	skippedAdHoc []data.Notice
}

// ChannelDataType values. These are produced by getChannelDataType (normalizing the
// API's SeriesDataType) and consumed by the compute-request and query-execution layers.
// An empty ChannelDataType (searched-but-not-found, or DataType nil) is treated as numeric.
const (
	ChannelDataTypeNumeric = "numeric"
	ChannelDataTypeString  = "string"
	ChannelDataTypeLog     = "log"
)

// queryTypeSQL marks a query that runs SQL instead of a Compute request.
const queryTypeSQL = "sql"

// queryTypeEvents marks a query that searches events for annotations.
const queryTypeEvents = "events"

// TagFilter is one row of a tag filter: a tag key, an operator, and the values to match.
type TagFilter struct {
	Key      string   `json:"key"`
	Operator string   `json:"operator"`
	Values   []string `json:"values"`
}

const (
	tagOpIn       = "="
	tagOpNotIn    = "!="
	tagOpRegex    = "=~"
	tagOpNotRegex = "!~"

	logSearchRegex = "regex"
)

func (row TagFilter) isRegex() bool {
	return row.Operator == tagOpRegex || row.Operator == tagOpNotRegex
}

// datasetTagFilters returns the rows that narrow a dataset. Log channels filter
// their log lines by tag instead, so they have none.
func (qm NominalQueryModel) datasetTagFilters() []TagFilter {
	if qm.ChannelDataType == ChannelDataTypeLog {
		return nil
	}
	return qm.filterRows()
}

// channelKey names the query's channel for a type lookup. ok is false when the query does not name
// a channel and its source.
func (qm NominalQueryModel) channelKey() (k channelKey, ok bool) {
	switch {
	case strings.TrimSpace(qm.Channel) == "":
		return channelKey{}, false
	case qm.DatasetRid != "":
		return channelKey{source: qm.DatasetRid, channel: qm.Channel}, true
	case strings.TrimSpace(qm.AssetRid) == "" || strings.TrimSpace(qm.DataScopeName) == "":
		return channelKey{}, false
	}
	return channelKey{source: qm.AssetRid, scope: qm.DataScopeName, channel: qm.Channel}, true
}

type templateSources struct {
	DatasetRid string `json:"datasetRid,omitempty"`
	AssetRid   string `json:"assetRid,omitempty"`
	RunRid     string `json:"runRid,omitempty"`
}

// templateVariable matches a variable reference that interpolation left in place.
var templateVariable = regexp.MustCompile(`\$\{?(\w+)`)

// ridPrefix finds each RID in a field, also after regex escaping, so the values of a
// multi-value variable are counted whatever format joined them. It matches the whole
// `ri.<service>.<instance>.<type>.` head, so an instance name ending in "ri" is not
// counted as a second RID.
var ridPrefix = regexp.MustCompile(`ri\\?\.[a-z][a-z0-9-]*\\?\.(?:[a-z0-9][a-z0-9-]*)?\\?\.[a-z][a-z0-9-]*\\?\.`)

func ridHasType(value, ridType string) bool {
	parsed, err := rid.ParseRID(value)
	return err == nil && parsed.Type == ridType
}

// multiValueRids splits a multi-value variable's text, in the default `{a,b}` or the regex
// `(a|b)` format, into its RIDs. It returns nil unless every value is a RID of ridType.
func multiValueRids(value, ridType string) []string {
	var values []string
	switch {
	case strings.HasPrefix(value, "{") && strings.HasSuffix(value, "}"):
		values = strings.Split(value[1:len(value)-1], ",")
	case strings.HasPrefix(value, "(") && strings.HasSuffix(value, ")"):
		values = strings.Split(strings.ReplaceAll(value[1:len(value)-1], `\.`, "."), "|")
	}
	for _, v := range values {
		if !ridHasType(v, ridType) {
			return nil
		}
	}
	return values
}

// unresolvedVariableError names a variable that interpolation left in value.
func unresolvedVariableError(value string) error {
	if unresolved := templateVariable.FindStringSubmatch(value); unresolved != nil {
		return fmt.Errorf("No variable named `$%s`.", unresolved[1]) //nolint:staticcheck // user-facing message
	}
	return nil
}

// ridFieldError checks a literal or templated RID field against the wanted RID
// type. raw is the field's text before interpolation, empty for a literal and for
// alert rules. An empty literal passes; the caller decides whether the field is
// required.
func ridFieldError(label, ridType, noun, value, raw string) error {
	if err := unresolvedVariableError(value); err != nil {
		return err
	}
	if n := len(ridPrefix.FindAllStringIndex(value, -1)); n > 1 {
		field := label
		if raw != "" {
			field += " `" + raw + "`"
		}
		return fmt.Errorf("%s has %d values. The %s field needs one %s.", field, n, label, ridType) //nolint:staticcheck // user-facing message
	}
	if raw == "" {
		if value != "" && !ridHasType(value, ridType) {
			return fmt.Errorf("`%s` is not %s.", value, noun) //nolint:staticcheck // user-facing message
		}
		return nil
	}
	switch {
	case value == "":
		return fmt.Errorf("%s is `%s`, currently empty. Check that variable.", label, raw) //nolint:staticcheck // user-facing message
	case ridHasType(value, ridType):
		return nil
	default:
		return fmt.Errorf("%s is `%s`, currently `%s`. That is not %s. Check that variable.", label, raw, value, noun) //nolint:staticcheck // user-facing message
	}
}

type preparedQueryKind int

const (
	preparedQueryConnectionTest preparedQueryKind = iota
	preparedQueryLegacy
	preparedQueryBatchable
	preparedQuerySQL
	preparedQueryEvents
)

type preparedQuery struct {
	Query backend.DataQuery
	Model NominalQueryModel
	Kind  preparedQueryKind
	// SQL is set for preparedQuerySQL queries.
	SQL *sqlutil.Query
	// Assets is set for preparedQueryEvents queries.
	Assets []rids.AssetRid
}

// prepareQueries turns raw Grafana queries into the runtime shape used by query execution, and
// returns the error response, by RefID, of each query that cannot run. Compute queries share one
// lookup of their runs and one of their channel types.
func (e *NominalQueryExecution) prepareQueries(ctx context.Context, queries []backend.DataQuery) ([]preparedQuery, map[string]backend.DataResponse) {
	failed := make(map[string]backend.DataResponse)
	var prepared, compute []preparedQuery
	var channels []channelKey
	for _, q := range queries {
		p, response := e.prepareQuery(q)
		switch {
		case response != nil:
			failed[q.RefID] = *response
		case p.Kind == preparedQueryBatchable:
			compute = append(compute, p)
		default:
			prepared = append(prepared, p)
		}
	}
	e.cacheRuns(ctx, compute)
	var resolved []preparedQuery
	for _, p := range compute {
		if p.Model.RunRid != "" {
			if response := e.resolveRun(ctx, &p.Model); response != nil {
				failed[p.Query.RefID] = *response
				continue
			}
		}
		if k, ok := p.Model.channelKey(); ok {
			channels = append(channels, k)
		}
		resolved = append(resolved, p)
	}
	var types map[channelKey]string
	if len(channels) > 0 {
		types = e.datasource.nominalCatalog.ChannelTypes(ctx, e.config, channels)
	}
	for _, p := range resolved {
		savedType := p.Model.ChannelDataType
		if k, ok := p.Model.channelKey(); ok && types[k] != "" {
			p.Model.ChannelDataType = types[k]
		}
		finished, response := finishComputeQuery(p, savedType)
		if response != nil {
			failed[p.Query.RefID] = *response
			continue
		}
		prepared = append(prepared, finished)
	}
	return prepared, failed
}

// cacheRuns looks up the uncached runs of queries in batches when there are several, so resolveRun
// finds them cached. A run whose batch fails is left for resolveRun to look up on its own.
func (e *NominalQueryExecution) cacheRuns(ctx context.Context, queries []preparedQuery) {
	d := e.datasource
	if d.runService == nil {
		return
	}
	scope := newCacheScope(ctx, e.config)
	var uncached []string
	for _, p := range queries {
		runRid := p.Model.RunRid
		if _, hit := d.runCache.lookup(scope, runRid); runRid != "" && !hit && !slices.Contains(uncached, runRid) {
			uncached = append(uncached, runRid)
		}
	}
	if len(uncached) > 1 {
		d.cacheRunBatches(ctx, e.config, uncached)
	}
}

// prepareQuery parses and validates one raw Grafana query. A compute query still needs its run and
// channel type, which prepareQueries looks up for all queries at once, and finishComputeQuery.
func (e *NominalQueryExecution) prepareQuery(q backend.DataQuery) (preparedQuery, *backend.DataResponse) {
	var qm NominalQueryModel
	if err := json.Unmarshal(q.JSON, &qm); err != nil {
		response := backend.ErrDataResponse(
			backend.StatusBadRequest,
			fmt.Sprintf("json unmarshal: %v", err),
		)
		return preparedQuery{}, &response
	}

	// An alert rule has no dashboard variables. One made from a panel keeps the panel's variable names in its
	// saved query, where they no longer describe the RID fields once the rule is edited.
	if e.fromAlert {
		qm.TemplateSources = templateSources{}
	}
	e.applyTemplateVariables(&qm)

	if qm.QueryType == "connectionTest" {
		return preparedQuery{Query: q, Model: qm, Kind: preparedQueryConnectionTest}, nil
	}
	if qm.QueryType == queryTypeSQL {
		sql, err := sqlutil.GetQuery(q)
		if err == nil && strings.TrimSpace(sql.RawSQL) == "" {
			err = errors.New("SQL query is empty")
		}
		if err != nil {
			response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, err.Error())
			return preparedQuery{}, &response
		}
		return preparedQuery{Query: q, Model: qm, Kind: preparedQuerySQL, SQL: sql}, nil
	}

	if qm.QueryType == queryTypeEvents {
		if len(qm.AssetRids) == 0 {
			response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, "select an asset")
			return preparedQuery{}, &response
		}
		assets := make([]rids.AssetRid, len(qm.AssetRids))
		for i, s := range qm.AssetRids {
			parsed, err := rid.ParseRID(s)
			if err != nil {
				response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, fmt.Sprintf("invalid asset RID %q: %v", s, err))
				return preparedQuery{}, &response
			}
			assets[i] = rids.AssetRid(parsed)
		}
		return preparedQuery{Query: q, Model: qm, Kind: preparedQueryEvents, Assets: assets}, nil
	}

	if err := e.validateQuery(qm); err != nil {
		log.DefaultLogger.Error("Query validation failed", "error", err)
		response := backend.ErrDataResponse(
			backend.StatusBadRequest,
			fmt.Sprintf("Query validation failed: %v", err),
		)
		return preparedQuery{}, &response
	}

	return preparedQuery{Query: q, Model: qm, Kind: preparedQueryBatchable}, nil
}

// finishComputeQuery checks and normalizes a query once its run and channel type are known.
// savedType is the channel type the query was saved with.
func finishComputeQuery(p preparedQuery, savedType string) (preparedQuery, *backend.DataResponse) {
	q, qm := p.Query, p.Model
	// A dataset variable can switch the source to one where the channel is not a log.
	if savedType == ChannelDataTypeLog && qm.ChannelDataType != ChannelDataTypeLog &&
		(qm.LogSearch != "" || slices.ContainsFunc(qm.TagFilters, TagFilter.isRegex)) {
		response := backend.ErrDataResponse(backend.StatusBadRequest, fmt.Sprintf("Channel `%s` is %s in this source, but the query's filters were written for a log channel.", qm.Channel, qm.ChannelDataType))
		return preparedQuery{}, &response
	}
	if prepErr := normalizeAggregations(&qm); prepErr != nil {
		return preparedQuery{}, prepErr
	}
	if err := normalizeTagFilters(&qm); err != nil {
		response := backend.ErrDataResponse(backend.StatusBadRequest, err.Error())
		return preparedQuery{}, &response
	}

	if qm.hasComputeSource() {
		missed := false
		if qm.Run != nil {
			if qm.ChannelDataType == ChannelDataTypeLog {
				// A scroll page reads from its line, which can lie outside Grafana's range.
				q.TimeRange, _ = logPageRange(q.TimeRange, qm)
			}
			clipped := qm.Run.clip(q.TimeRange)
			from, to := clipped.From.UnixMilli(), clipped.To.UnixMilli()
			missed = from > to
			// The server reads only the run's points, so an overlap too short to bucket is sent as the
			// whole range: a range that touches the run, or a run shorter than a millisecond.
			if from < to {
				q.TimeRange = clipped
			}
		}
		// Rows that contradict each other match no series, so they get the no-data notice
		// here instead of a request.
		if qm.tagFiltersContradict() {
			response := noMatchResponse(qm)
			noteSkippedAdHoc(response, qm)
			setRunWindow(response.Frames, qm, missed)
			return preparedQuery{}, &response
		}
		if missed {
			response := runMissResponse(qm)
			return preparedQuery{}, &response
		}
		qm.Points = resolvePointBudget(qm.ChannelDataType, q.MaxDataPoints)
		qm.Range = q.TimeRange
		return preparedQuery{Query: q, Model: qm, Kind: preparedQueryBatchable}, nil
	}

	return preparedQuery{Query: q, Model: qm, Kind: preparedQueryLegacy}, nil
}

// resolveRun fetches the query's run and checks it against the asset. A run alone takes the asset
// of a single-asset run, in memory only.
func (e *NominalQueryExecution) resolveRun(ctx context.Context, qm *NominalQueryModel) *backend.DataResponse {
	fail := func(status backend.Status, msg string) *backend.DataResponse {
		response := backend.ErrDataResponse(status, msg)
		return &response
	}
	run, err := e.datasource.fetchRun(ctx, e.config, qm.RunRid)
	if err != nil {
		logErrorWithConjureFields("Failed to fetch run", err, "runRid", qm.RunRid)
		return fail(grafanaStatus(status.Code(err)), "Failed to load run: "+status.Convert(err).Message())
	}
	if run == nil {
		return fail(backend.StatusBadRequest, fmt.Sprintf("Run `%s` not found.", cmp.Or(qm.TemplateSources.RunRid, qm.RunRid)))
	}
	candidates := run.AssetRids
	if assets := multiValueRids(qm.AssetRid, "asset"); assets != nil {
		candidates = assets
	} else if qm.AssetRid != "" {
		candidates = []string{qm.AssetRid}
	}
	inRun := slices.DeleteFunc(slices.Clone(candidates), func(a string) bool { return !slices.Contains(run.AssetRids, a) })
	switch {
	case len(inRun) == 1:
		qm.AssetRid = inRun[0]
	case len(inRun) == 0 && qm.AssetRid != "":
		asset := "`" + qm.AssetRid + "`"
		if raw := qm.TemplateSources.AssetRid; raw != "" {
			asset = fmt.Sprintf("`%s`, currently %s,", raw, asset)
		}
		return fail(backend.StatusBadRequest, fmt.Sprintf("Asset %s is not part of run %s.", asset, run.label()))
	case len(inRun) == 0:
		return fail(backend.StatusBadRequest, fmt.Sprintf("Run %s has no assets.", run.label()))
	case qm.AssetRid != "":
		field := "Asset"
		if raw := qm.TemplateSources.AssetRid; raw != "" {
			field += " `" + raw + "`"
		}
		return fail(backend.StatusBadRequest, fmt.Sprintf("%s has %d values in run %s. The Asset field needs one asset.", field, len(inRun), run.label()))
	default:
		return fail(backend.StatusBadRequest, fmt.Sprintf("Run %s has %d assets. Choose one of them as the asset.", run.label(), len(inRun)))
	}
	qm.Run = run
	return nil
}

func normalizeAggregations(qm *NominalQueryModel) *backend.DataResponse {
	qm.ExplicitAggregations = len(qm.Aggregations) > 0
	if qm.ChannelDataType == ChannelDataTypeString || qm.ChannelDataType == ChannelDataTypeLog {
		return nil
	}

	if !qm.ExplicitAggregations {
		qm.Aggregations = []string{AggMean}
		return nil
	}
	if slices.Contains(qm.Aggregations, AggLTTB) {
		if slices.ContainsFunc(qm.Aggregations, func(agg string) bool { return agg != AggLTTB }) {
			response := backend.ErrDataResponse(backend.StatusBadRequest, "LTTB cannot be combined with bucket aggregations")
			return &response
		}
	}

	deduped, badAgg := validateAndDedup(qm.Aggregations)
	if badAgg != "" {
		response := backend.ErrDataResponse(
			backend.StatusBadRequest,
			fmt.Sprintf("unsupported aggregation %q; valid options are %s", badAgg, validAggregationNames()),
		)
		return &response
	}
	qm.Aggregations = deduped
	return nil
}

// normalizeTagFilters drops rows that cannot narrow the result, rejects rows with values but no
// key and rows the channel type cannot use, drops blank split keys and rejects those with an
// unknown variable, and checks that a log search regex compiles. An ad hoc row the query cannot
// use is left out with a notice instead, since ad hoc filters reach every panel. A `=` row with no
// values, for example from a variable with no options, is kept so it matches nothing, while `!=`,
// `=~` and `!~` rows with no values are dropped. It runs after channel inference so the rules see
// the inferred type.
func normalizeTagFilters(qm *NominalQueryModel) error {
	isLog := qm.ChannelDataType == ChannelDataTypeLog
	if isLog && qm.LogSearchMode == logSearchRegex && qm.LogSearch != "" {
		if _, err := regexp.Compile(qm.LogSearch); err != nil {
			return fmt.Errorf("Log search regex does not compile: %v.", err) //nolint:staticcheck // user-facing message
		}
	}
	rows := make([]TagFilter, 0, len(qm.TagFilters))
	for _, row := range usableRows(qm.TagFilters) {
		if err := tagFilterError(row, isLog); err != nil {
			return err
		}
		rows = append(rows, row)
	}
	qm.TagFilters = rows
	qm.AdHocFilters = slices.DeleteFunc(usableRows(qm.AdHocFilters), func(row TagFilter) bool {
		err := tagFilterError(row, isLog)
		if err == nil {
			return false
		}
		// A regex row meant for log panels is expected on other panels, so it is only info.
		severity := data.NoticeSeverityWarning
		if row.isRegex() && !isLog {
			severity = data.NoticeSeverityInfo
		}
		qm.skippedAdHoc = append(qm.skippedAdHoc, data.Notice{
			Severity: severity,
			Text:     fmt.Sprintf("Ad hoc filter `%s` is not applied. %v", formatTagFilter(row), err),
		})
		return true
	})
	if !isLog {
		qm.SplitByTags = slices.DeleteFunc(qm.SplitByTags, func(key string) bool { return strings.TrimSpace(key) == "" })
		for _, key := range qm.SplitByTags {
			if err := unresolvedVariableError(key); err != nil {
				return err
			}
		}
	}
	return nil
}

// usableRows leaves out the rows with no values that cannot narrow the result.
func usableRows(rows []TagFilter) []TagFilter {
	return slices.DeleteFunc(slices.Clone(rows), func(row TagFilter) bool {
		return len(row.Values) == 0 && (row.Key == "" || row.Operator == tagOpNotIn || row.isRegex())
	})
}

// filterRows returns the query's own rows followed by the ad hoc rows a log query keeps apart.
func (qm NominalQueryModel) filterRows() []TagFilter {
	return slices.Concat(qm.TagFilters, qm.AdHocFilters)
}

// contradictoryTagFilters reports whether the rows, which are ANDed, can match no series: the
// `=` rows of a key share no value, or `!=` rows exclude every value the `=` rows allow.
func contradictoryTagFilters(rows []TagFilter) bool {
	allowed := map[string][]string{}
	for _, row := range rows {
		if row.Operator != tagOpIn {
			continue
		}
		if prev, ok := allowed[row.Key]; ok {
			allowed[row.Key] = slices.DeleteFunc(prev, func(v string) bool { return !slices.Contains(row.Values, v) })
		} else {
			allowed[row.Key] = slices.Clone(row.Values)
		}
	}
	for _, row := range rows {
		if row.Operator == tagOpNotIn {
			if prev, ok := allowed[row.Key]; ok {
				allowed[row.Key] = slices.DeleteFunc(prev, func(v string) bool { return slices.Contains(row.Values, v) })
			}
		}
	}
	for _, values := range allowed {
		if len(values) == 0 {
			return true
		}
	}
	return false
}

func tagFilterError(row TagFilter, isLog bool) error {
	isRegex := row.isRegex()
	switch {
	case row.Key == "":
		return errors.New("A tag filter has values but no tag key.") //nolint:staticcheck // user-facing message
	case row.Operator != tagOpIn && row.Operator != tagOpNotIn && !isRegex:
		return fmt.Errorf("Tag filter `%s` uses `%s`, which is not supported.", row.Key, row.Operator) //nolint:staticcheck // user-facing message
	case !isLog && isRegex:
		return fmt.Errorf("Tag filter `%s` uses `%s`, which only log queries support.", row.Key, row.Operator) //nolint:staticcheck // user-facing message
	case isRegex && len(row.Values) != 1:
		return fmt.Errorf("Tag filter `%s` with `%s` takes one pattern.", row.Key, row.Operator) //nolint:staticcheck // user-facing message
	}
	// Only the key is checked. A value such as `$GPGGA` can be literal text.
	if templateVariable.MatchString(row.Key) {
		return fmt.Errorf("Tag key `%s` has no value.", row.Key) //nolint:staticcheck // user-facing message
	}
	if isRegex {
		if _, err := regexp.Compile(row.Values[0]); err != nil {
			return fmt.Errorf("Tag filter `%s` regex does not compile: %v.", row.Key, err) //nolint:staticcheck // user-facing message
		}
	}
	return nil
}

// interpolateTemplateVariables replaces template variables in strings.
// It supports both ${var} and $var syntax. The ${var} form is processed first
// so that a bare $var replacement cannot accidentally corrupt a ${othervar}
// token that happens to share a prefix (e.g. key "o" must not match inside
// "${othervar}"). The bare $var form uses a word-boundary regex so it only
// matches when the key name ends at a non-word character (or end-of-string).
func interpolateTemplateVariables(input string, variables map[string]interface{}) string {
	if variables == nil {
		return input
	}

	result := input
	for key, value := range variables {
		valueStr := fmt.Sprintf("%v", value)

		// Replace ${var} form first (unambiguous).
		result = strings.ReplaceAll(result, fmt.Sprintf("${%s}", key), valueStr)

		// Replace bare $var form only as a whole token: must not be immediately
		// followed by a word character so that $foo does not match inside $foobar.
		bareRe := regexp.MustCompile(`\$` + regexp.QuoteMeta(key) + `(\W|$)`)
		result = bareRe.ReplaceAllStringFunc(result, func(match string) string {
			// Preserve any trailing non-word character that was part of the match.
			suffix := match[len("$"+key):]
			return valueStr + suffix
		})
	}

	return result
}

// applyTemplateVariables applies template variable interpolation to query fields.
//
// Defense-in-depth: Grafana's SDK resolves dashboard template variables before
// the query JSON reaches the backend in most panel flows, so by the time
// QueryData is called the variables in qm.AssetRid / qm.Channel etc. are
// usually already substituted. However, variables passed explicitly via the
// TemplateVariables field of the query model (populated by the frontend for
// variable-panel queries and programmatic calls) are NOT resolved by the SDK,
// so this server-side pass is still needed for those paths.
func (e *NominalQueryExecution) applyTemplateVariables(qm *NominalQueryModel) {
	if qm.TemplateVariables == nil {
		return
	}

	qm.DatasetRid = interpolateTemplateVariables(qm.DatasetRid, qm.TemplateVariables)
	qm.AssetRid = interpolateTemplateVariables(qm.AssetRid, qm.TemplateVariables)
	qm.RunRid = interpolateTemplateVariables(qm.RunRid, qm.TemplateVariables)
	qm.Channel = interpolateTemplateVariables(qm.Channel, qm.TemplateVariables)
	qm.DataScopeName = interpolateTemplateVariables(qm.DataScopeName, qm.TemplateVariables)
	qm.QueryText = interpolateTemplateVariables(qm.QueryText, qm.TemplateVariables)
}

// hasComputeSource reports whether the query names a channel on a dataset, an asset or a run.
func (qm NominalQueryModel) hasComputeSource() bool {
	return qm.Channel != "" && (qm.DatasetRid != "" || qm.AssetRid != "" || qm.RunRid != "")
}

// validateQuery validates query parameters similar to pure-ts implementation
func (e *NominalQueryExecution) validateQuery(qm NominalQueryModel) error {
	if err := ridFieldError("Dataset", "dataset", "a dataset RID", qm.DatasetRid, qm.TemplateSources.DatasetRid); err != nil {
		return err
	}
	// One run can pick its asset out of several; resolveRun does that.
	runPicksAsset := ridHasType(qm.RunRid, "run") && multiValueRids(qm.AssetRid, "asset") != nil
	if err := ridFieldError("Asset", "asset", "an asset RID", qm.AssetRid, qm.TemplateSources.AssetRid); err != nil && !runPicksAsset {
		return err
	}
	if qm.RunRid == "" && qm.TemplateSources.RunRid != "" && qm.AssetRid == "" {
		return fmt.Errorf("Run is `%s`, which is on All or empty. Pick an asset, or pick one run.", qm.TemplateSources.RunRid) //nolint:staticcheck // user-facing message
	}
	if err := ridFieldError("Run", "run", "a run RID", qm.RunRid, qm.TemplateSources.RunRid); err != nil {
		return err
	}
	if qm.DatasetRid != "" && (qm.AssetRid != "" || qm.RunRid != "") {
		return errors.New("A query reads from a dataset, or from an asset or a run, not both.") //nolint:staticcheck // user-facing message
	}

	// Check if we have either Nominal-specific fields or legacy fields
	hasNominalQuery := qm.hasComputeSource()
	hasLegacyQuery := qm.QueryText != ""
	hasConstantQuery := qm.Constant != 0

	if !hasNominalQuery && !hasLegacyQuery && !hasConstantQuery {
		return fmt.Errorf("query must have either dataset/channel or asset/channel parameters, query text, or constant value")
	}

	// Validate Nominal query fields
	if hasNominalQuery {
		if strings.TrimSpace(qm.Channel) == "" {
			return fmt.Errorf("channel cannot be empty")
		}
		// The compute API needs the data scope to locate an asset's channel; a dataset has none.
		// The frontend filterQuery also enforces this; this is defense-in-depth.
		if (qm.AssetRid != "" || qm.RunRid != "") && strings.TrimSpace(qm.DataScopeName) == "" {
			return fmt.Errorf("dataScopeName is required for asset/channel queries")
		}
	}

	return nil
}
