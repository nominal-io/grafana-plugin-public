package plugin

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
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
	// StructFieldPath picks the field a struct channel query reads, such as `meta.span.max` or
	// `items[0].value`. StructFieldType is that field's type, numeric (the default) or string.
	StructFieldPath string `json:"structFieldPath,omitempty"`
	StructFieldType string `json:"structFieldType,omitempty"`
	// StructFieldPathSource is the field path's text before interpolation, set when it holds a
	// variable. It is kept apart from TemplateSources, since a variable in the path does not change
	// the channel's type.
	StructFieldPathSource string `json:"structFieldPathSource,omitempty"`
	// ArrayIndex picks the element an array channel query reads, counted from 0. Empty means 0.
	// ArrayIndexSource is its text before interpolation, set when it holds a variable.
	ArrayIndex       string `json:"arrayIndex,omitempty"`
	ArrayIndexSource string `json:"arrayIndexSource,omitempty"`
	// ArrayAllElements reads every element of an array channel instead of one index, as the last
	// array in each time bucket.
	ArrayAllElements bool `json:"arrayAllElements,omitempty"`
	// TemplateSources holds each templated field's text before interpolation, so errors can name the
	// variable and a channel whose name or source a variable picked has its type looked up.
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
	ChannelDataTypeStruct  = "struct"
	// Arrays of numbers and of strings. A query reads one element.
	ChannelDataTypeDoubleArray = "double_array"
	ChannelDataTypeStringArray = "string_array"
)

const supportedChannelTypesText = "This data source can query numeric, string, log, struct and array channels."

// supportedChannelDataType reports whether a query can read a channel of this type. An empty
// type is an untyped channel, queried as numeric.
func supportedChannelDataType(t string) bool {
	switch t {
	case "", ChannelDataTypeNumeric, ChannelDataTypeString, ChannelDataTypeLog, ChannelDataTypeStruct,
		ChannelDataTypeDoubleArray, ChannelDataTypeStringArray:
		return true
	}
	return false
}

// valueType is the type of the values a query reads: the channel's type, for a struct channel
// the type of the field it reads, and for an array channel the type of its elements.
func (qm NominalQueryModel) valueType() string {
	switch qm.ChannelDataType {
	case ChannelDataTypeStruct:
		return cmp.Or(qm.StructFieldType, ChannelDataTypeNumeric)
	case ChannelDataTypeDoubleArray:
		return ChannelDataTypeNumeric
	case ChannelDataTypeStringArray:
		return ChannelDataTypeString
	}
	return qm.ChannelDataType
}

func (qm NominalQueryModel) isArray() bool {
	return qm.ChannelDataType == ChannelDataTypeDoubleArray || qm.ChannelDataType == ChannelDataTypeStringArray
}

// wholeArray reports whether the query reads every element of an array channel.
func (qm NominalQueryModel) wholeArray() bool {
	return qm.isArray() && qm.ArrayAllElements
}

// seriesName names the query's series: the channel, followed by the field of a struct channel or
// the index of an array channel.
func (qm NominalQueryModel) seriesName() string {
	if qm.ChannelDataType == ChannelDataTypeStruct {
		return qm.Channel + "." + qm.StructFieldPath
	}
	if qm.isArray() {
		index, _ := qm.arrayIndex()
		return fmt.Sprintf("%s[%d]", qm.Channel, index)
	}
	return qm.Channel
}

// defaultIndexNotice says that an array channel query without an index reads element 0. The editor
// sets the index, so this is a templated channel, an older saved query or an API caller.
func (qm NominalQueryModel) defaultIndexNotice() string {
	if !qm.isArray() || qm.wholeArray() || strings.TrimSpace(qm.ArrayIndex) != "" {
		return ""
	}
	return fmt.Sprintf("Channel `%s` is an array channel; reading element 0. Set an index to read another.", qm.Channel)
}

var wholeNumber = regexp.MustCompile(`^\d+$`)

// arrayIndex parses the element an array channel query reads. An empty index is 0.
func (qm NominalQueryModel) arrayIndex() (int, error) {
	index, raw := strings.TrimSpace(qm.ArrayIndex), qm.ArrayIndexSource
	shown := "`" + index + "`"
	if raw != "" {
		if index == "" {
			return 0, fmt.Errorf("Index is `%s`, currently empty. Check that variable.", raw) //nolint:staticcheck // user-facing message
		}
		shown = fmt.Sprintf("`%s`, currently `%s`", raw, index)
	}
	if index == "" {
		return 0, nil
	}
	if err := unresolvedVariableError(index); err != nil {
		return 0, err
	}
	// A multi-value variable interpolates to {1,2}, which is not a number either. Compute takes a
	// 32-bit index.
	n, err := strconv.ParseInt(index, 10, 32)
	if err != nil || !wholeNumber.MatchString(index) {
		return 0, fmt.Errorf("Index is %s. The index takes a single whole number, 0 or more.", shown) //nolint:staticcheck // user-facing message
	}
	return int(n), nil
}

// structFieldError checks the field a struct channel query reads.
func (qm NominalQueryModel) structFieldError() error {
	path, raw := strings.TrimSpace(qm.StructFieldPath), qm.StructFieldPathSource
	if raw != "" {
		switch {
		case path == "":
			return fmt.Errorf("Field path is `%s`, currently empty. Check that variable.", raw) //nolint:staticcheck // user-facing message
		// A multi-value variable interpolates to {a,b}.
		case strings.HasPrefix(path, "{") && strings.HasSuffix(path, "}") && strings.Contains(path, ","):
			return fmt.Errorf("Field path is `%s`, currently `%s`. The field path takes a single value.", raw, path) //nolint:staticcheck // user-facing message
		}
	}
	if path == "" {
		return fmt.Errorf("Channel `%s` is a struct channel. Set a field path to read one of its fields.", qm.Channel) //nolint:staticcheck // user-facing message
	}
	if err := unresolvedVariableError(qm.StructFieldPath); err != nil {
		return err
	}
	if !validStructFieldPath(path) {
		return fmt.Errorf("Field path `%s` is not valid. Use keys separated by dots and [n] for array elements, for example items[0].value.", path) //nolint:staticcheck // user-facing message
	}
	switch qm.StructFieldType {
	case "", ChannelDataTypeNumeric, ChannelDataTypeString:
		return nil
	}
	return fmt.Errorf("Field type `%s` is not numeric or string.", qm.StructFieldType) //nolint:staticcheck // user-facing message
}

// A field path is keys and [n] indices, with a dot or nothing between them. A key is any run of
// characters other than `.`, `[` and `]`.
var (
	structFieldPathPattern  = regexp.MustCompile(`^(?:[^.\[\]]+|\[\d+\])(?:\.?(?:[^.\[\]]+|\[\d+\]))*$`)
	structFieldIndexPattern = regexp.MustCompile(`\[(\d+)\]`)
)

// validStructFieldPath reports whether path is a field path Compute can read. An index must fit in
// a 32-bit signed integer.
func validStructFieldPath(path string) bool {
	if !structFieldPathPattern.MatchString(path) {
		return false
	}
	for _, m := range structFieldIndexPattern.FindAllStringSubmatch(path, -1) {
		if _, err := strconv.ParseInt(m[1], 10, 32); err != nil {
			return false
		}
	}
	return true
}

// channelTypeName names a channel type with its article, such as "a numeric" or "an unknown". An
// empty type is numeric.
func channelTypeName(t string) string {
	name := strings.ReplaceAll(cmp.Or(t, ChannelDataTypeNumeric), "_", " ")
	if strings.ContainsAny(name[:1], "aeiou") {
		return "an " + name
	}
	return "a " + name
}

// wrongChannelTypeResponse reports a query saved with another type than its channel has.
func wrongChannelTypeResponse(channel, saved, actual string) backend.DataResponse {
	return backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream,
		fmt.Sprintf("Channel `%s` is saved as %s channel, but it is %s channel. %s Re-select the channel to update its type.",
			channel, channelTypeName(saved), channelTypeName(actual), supportedChannelTypesText))
}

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

type templateSources struct {
	DatasetRid    string `json:"datasetRid,omitempty"`
	AssetRid      string `json:"assetRid,omitempty"`
	RunRid        string `json:"runRid,omitempty"`
	Channel       string `json:"channel,omitempty"`
	DataScopeName string `json:"dataScopeName,omitempty"`
}

// needsTypeLookup reports whether the query's saved channel type may be wrong: it has none, or a
// variable picked the channel or its source, where the same name can have another type.
func (qm NominalQueryModel) needsTypeLookup() bool {
	return qm.ChannelDataType == "" || qm.TemplateSources != templateSources{}
}

// channelKey names the query's channel for a type lookup.
func (qm NominalQueryModel) channelKey() channelKey {
	if qm.DatasetRid != "" {
		return channelKey{source: qm.DatasetRid, channel: qm.Channel}
	}
	return channelKey{source: qm.AssetRid, scope: qm.DataScopeName, channel: qm.Channel}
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
	preparedQueryBatchable preparedQueryKind = iota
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
	// unchecked is the compute query before finishComputeQuery, kept when it runs with its saved
	// channel type because no lookup gave it one.
	unchecked *preparedQuery
}

// prepareQueries turns raw Grafana queries into the runtime shape used by query execution, and
// returns the error response, by RefID, of each query that cannot run. Compute queries share one
// lookup of their runs and one of the channel types they need.
func (e *NominalQueryExecution) prepareQueries(ctx context.Context, queries []backend.DataQuery) ([]preparedQuery, map[string]backend.DataResponse) {
	failed := make(map[string]backend.DataResponse)
	var prepared, compute []preparedQuery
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
	var lookups []channelKey
	for _, p := range compute {
		if p.Model.RunRid != "" {
			if response := e.resolveRun(ctx, &p.Model); response != nil {
				failed[p.Query.RefID] = *response
				continue
			}
		}
		if p.Model.needsTypeLookup() {
			lookups = append(lookups, p.Model.channelKey())
		}
		resolved = append(resolved, p)
	}

	var types map[channelKey]string
	if len(lookups) > 0 {
		types = e.datasource.nominalCatalog.ChannelTypes(ctx, e.config, lookups, false)
	}
	for _, p := range resolved {
		savedType := p.Model.ChannelDataType
		unchecked := p
		t := types[p.Model.channelKey()]
		if t != "" {
			p.Model.ChannelDataType = t
		}
		finished, response := finishComputeQuery(p, savedType)
		if response != nil {
			failed[p.Query.RefID] = *response
			continue
		}
		if t == "" {
			finished.unchecked = &unchecked
		}
		prepared = append(prepared, finished)
	}
	return prepared, failed
}

// cacheRuns looks up the uncached runs of queries in one call when there are several, so resolveRun
// finds them cached.
func (e *NominalQueryExecution) cacheRuns(ctx context.Context, queries []preparedQuery) {
	d := e.datasource
	if d.runService == nil {
		return
	}
	var uncached []string
	for _, p := range queries {
		runRid := p.Model.RunRid
		if _, hit := d.runCache.lookup(runCacheKey(ctx, e.config, runRid)); runRid != "" && !hit && !slices.Contains(uncached, runRid) {
			uncached = append(uncached, runRid)
		}
	}
	if len(uncached) < 2 {
		return
	}
	for batch := range slices.Chunk(uncached, runBatchSize) {
		d.cacheRuns(ctx, e.config, batch)
	}
}

// prepareQuery parses and validates one raw Grafana query. A compute query still needs its run and
// channel type, which prepareQueries looks up for all queries at once.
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
		response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, fmt.Sprintf("Query validation failed: %v", err))
		return preparedQuery{}, &response
	}
	return preparedQuery{Query: q, Model: qm, Kind: preparedQueryBatchable}, nil
}

// finishComputeQuery checks and normalizes a compute query once its run and channel type are known.
// savedType is the channel type the query was saved with.
func finishComputeQuery(p preparedQuery, savedType string) (preparedQuery, *backend.DataResponse) {
	q, qm := p.Query, p.Model
	if !supportedChannelDataType(qm.ChannelDataType) {
		response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream,
			fmt.Sprintf("Channel `%s` is %s channel. %s", qm.Channel, channelTypeName(qm.ChannelDataType), supportedChannelTypesText))
		return preparedQuery{}, &response
	}
	if qm.ChannelDataType == ChannelDataTypeStruct {
		if err := qm.structFieldError(); err != nil {
			response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, err.Error())
			return preparedQuery{}, &response
		}
		qm.StructFieldPath = strings.TrimSpace(qm.StructFieldPath)
	}
	if qm.wholeArray() {
		// Each bucket holds the last array, so there is nothing to aggregate. Split keys would add
		// labels next to the index label the per-element fields are told apart by.
		qm.Aggregations, qm.SplitByTags = nil, nil
	} else if qm.isArray() {
		if _, err := qm.arrayIndex(); err != nil {
			response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, err.Error())
			return preparedQuery{}, &response
		}
	}
	// A dataset variable can switch the source to one where the channel is not a log.
	if savedType == ChannelDataTypeLog && qm.ChannelDataType != ChannelDataTypeLog &&
		(qm.LogSearch != "" || slices.ContainsFunc(qm.TagFilters, TagFilter.isRegex)) {
		response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, fmt.Sprintf("Channel `%s` is %s in this source, but the query's filters were written for a log channel.", qm.Channel, qm.ChannelDataType))
		return preparedQuery{}, &response
	}
	if !qm.wholeArray() {
		if prepErr := normalizeAggregations(&qm); prepErr != nil {
			return preparedQuery{}, prepErr
		}
	}
	if err := normalizeTagFilters(&qm); err != nil {
		response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, err.Error())
		return preparedQuery{}, &response
	}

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

// resolveRun fetches the query's run and checks it against the asset. A run alone takes the asset
// of a single-asset run, in memory only.
func (e *NominalQueryExecution) resolveRun(ctx context.Context, qm *NominalQueryModel) *backend.DataResponse {
	fail := func(status backend.Status, msg string) *backend.DataResponse {
		response := backend.ErrDataResponseWithSource(status, backend.ErrorSourceDownstream, msg)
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
	if t := qm.valueType(); t == ChannelDataTypeString || t == ChannelDataTypeLog {
		return nil
	}

	if !qm.ExplicitAggregations {
		qm.Aggregations = []string{AggMean}
		return nil
	}
	if slices.Contains(qm.Aggregations, AggLTTB) {
		if slices.ContainsFunc(qm.Aggregations, func(agg string) bool { return agg != AggLTTB }) {
			response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream, "LTTB cannot be combined with bucket aggregations")
			return &response
		}
	}

	deduped, badAgg := validateAndDedup(qm.Aggregations)
	if badAgg != "" {
		response := backend.ErrDataResponseWithSource(backend.StatusBadRequest, backend.ErrorSourceDownstream,
			fmt.Sprintf("unsupported aggregation %q; valid options are %s", badAgg, validAggregationNames()))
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
// `=~` and `!~` rows with no values are dropped. It runs after the channel type lookup so the rules
// see the looked-up type.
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

// hasComputeSource reports whether the query names a channel on a dataset, an asset or a run.
func (qm NominalQueryModel) hasComputeSource() bool {
	return qm.Channel != "" && (qm.DatasetRid != "" || qm.AssetRid != "" || qm.RunRid != "")
}

// validateQuery checks that a compute query names a channel and a source.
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

	if !qm.hasComputeSource() {
		return fmt.Errorf("query must have a channel and an asset, run or dataset")
	}
	if strings.TrimSpace(qm.Channel) == "" {
		return fmt.Errorf("channel cannot be empty")
	}
	// The compute API needs the data scope to locate an asset's channel; a dataset has none.
	// The frontend filterQuery also enforces this; this is defense-in-depth.
	if (qm.AssetRid != "" || qm.RunRid != "") && strings.TrimSpace(qm.DataScopeName) == "" {
		return fmt.Errorf("dataScopeName is required for asset/channel queries")
	}

	return nil
}
