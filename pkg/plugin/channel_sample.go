package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	computev1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/compute/v1"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/uuid"
)

const (
	// channelSampleTimeout bounds the sample call. A long range can take minutes on a large channel.
	channelSampleTimeout = 30 * time.Second
	// sampleArrayLimit is how many elements of each array in a struct sample are kept.
	sampleArrayLimit = 16
	// sampleValueLimit is how many leaf values a struct sample keeps in all.
	sampleValueLimit = 1000
)

// channelSampleRequest asks for the latest value of a struct or array channel in a range, read from the
// same source and tag filters as the query. From and To are epoch milliseconds.
type channelSampleRequest struct {
	Source          tagSearchSource `json:"source"`
	Channel         string          `json:"channel"`
	ChannelDataType string          `json:"channelDataType"`
	TagFilters      []TagFilter     `json:"tagFilters"`
	From            int64           `json:"from"`
	To              int64           `json:"to"`
}

// channelSampleResponse is empty when the range holds no value. A struct sample has Value, trimmed when
// Truncated is set; an array sample has only Length.
type channelSampleResponse struct {
	Time      int64 `json:"time,omitempty"`
	Value     any   `json:"value,omitempty"`
	Length    *int  `json:"length,omitempty"`
	Truncated bool  `json:"truncated,omitempty"`
}

// handleChannelSample returns the latest value of a struct channel, or the length of the latest value of
// an array channel.
func (h *NominalResourceHandler) handleChannelSample(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	if ok, err := requirePost(req, sender); !ok {
		return err
	}
	var body channelSampleRequest
	if ok, err := decodeResourceJSON(req.Body, sender, &body, "Failed to parse channel sample request body"); !ok {
		return err
	}
	s := body.Source
	var message string
	switch {
	case !hasSearchableSource(s) || body.Channel == "":
		message = "A source and a channel are required."
	case body.From >= body.To:
		message = "from must be before to."
	case !slices.Contains([]string{ChannelDataTypeStruct, ChannelDataTypeDoubleArray, ChannelDataTypeStringArray}, body.ChannelDataType):
		message = "Samples are only available for struct and array channels."
	case hasUnresolvedTemplateVariable(body.Channel, s.AssetRid, s.DataScopeName, s.DatasetRid, s.RunRid):
		message = "Resolve the dashboard variables to load a sample."
	}
	if message != "" {
		return jsonErrorResponse(sender, http.StatusBadRequest, message)
	}
	qm := NominalQueryModel{
		AssetRid: s.AssetRid, DataScopeName: s.DataScopeName, DatasetRid: s.DatasetRid, RunRid: s.RunRid,
		Channel: body.Channel, TagFilters: searchableTagFilters(body.TagFilters),
	}
	if qm.tagFiltersContradict() {
		return jsonMarshalResponse(sender, http.StatusOK, channelSampleResponse{})
	}
	if h.datasource.computeGRPC == nil {
		return jsonErrorResponse(sender, http.StatusBadRequest, "Samples are unavailable: "+h.datasource.grpcErr.Error())
	}
	config, ok, err := h.datasource.loadResourceSettings(ctx, sender, "channel sample: failed to load settings")
	if !ok {
		return err
	}

	sample, err := h.datasource.computeLatestValue(ctx, config, qm, body.ChannelDataType,
		backend.TimeRange{From: time.UnixMilli(body.From), To: time.UnixMilli(body.To)})
	if err != nil {
		logErrorWithConjureFields("Channel sample failed", err)
		if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			return jsonErrorResponse(sender, http.StatusGatewayTimeout,
				fmt.Sprintf("Loading a sample timed out after %gs. Narrow the time range.", channelSampleTimeout.Seconds()))
		}
		if strings.Contains(extractErrorDetails(err).Name, "ChannelHasWrongType") {
			return jsonErrorResponse(sender, http.StatusBadRequest, fmt.Sprintf(
				"Channel `%s` is not %s channel. Re-select the channel to update its type.", body.Channel, channelTypeName(body.ChannelDataType)))
		}
		failed := nominalErrorResponse("Loading a sample failed", err, !config.UsesOAuth())
		return jsonErrorResponse(sender, int(failed.Status), failed.Error.Error())
	}
	return jsonMarshalResponse(sender, http.StatusOK, sample)
}

// computeLatestValue returns the latest value of a struct or array channel in timeRange, under
// channelSampleTimeout.
func (d *Datasource) computeLatestValue(ctx context.Context, config *models.PluginSettings, qm NominalQueryModel, dataType string,
	timeRange backend.TimeRange) (channelSampleResponse, error) {
	token := bearertoken.Token(config.Secrets.AuthToken)
	requestID := uuid.NewUUID()
	callCtx, cancel := context.WithTimeout(ctx, channelSampleTimeout)
	outcomes, err := d.batchComputeGRPC(callCtx, token, []*computev1.ExecutionInput{executionInput(sampleSpec(qm, dataType), timeRange, requestID)})
	cancel()
	// Kill only when nothing answered: the caller cancelled, the deadline passed or the connection dropped.
	if needsKill(ctx, err) {
		ua, _ := userAgentComponentsFromContext(ctx)
		d.enqueueKill(requestID, killTarget{token: token, ua: ua})
	}
	switch {
	case err != nil:
		return channelSampleResponse{}, err
	case len(outcomes) != 1:
		return channelSampleResponse{}, fmt.Errorf("got %d results for one sample", len(outcomes))
	case outcomes[0].GetOutcome().GetFailure() != nil:
		return channelSampleResponse{}, failureError(outcomes[0].GetOutcome().GetFailure())
	}
	return readChannelSample(outcomes[0].GetOutcome().GetSuccess())
}

// arrayLengthTTL is how long the latest length of an array channel is kept for whole-array queries.
const arrayLengthTTL = 5 * time.Minute

// latestArrayLength returns the length of the latest value of qm's array channel in timeRange, or
// nil when the range holds none. It is cached per channel, source and filters, and per user in
// sign-in mode, without regard to the range.
func (d *Datasource) latestArrayLength(ctx context.Context, config *models.PluginSettings, qm NominalQueryModel, timeRange backend.TimeRange) (*int, error) {
	// The fields are strings and filter rows, which always marshal.
	scope, _ := json.Marshal([]any{qm.ChannelDataType, qm.Channel, qm.DatasetRid, qm.AssetRid, qm.RunRid, qm.DataScopeName, qm.computeTagFilters()})
	key := oauthCacheKey(ctx, config.UsesOAuth(), config.Secrets.AuthToken, string(scope))
	return d.arrayLengths.get(ctx, key, func(loadCtx context.Context) (*int, error) {
		sample, err := d.computeLatestValue(loadCtx, config, qm, qm.ChannelDataType, timeRange)
		return sample.Length, err
	})
}

// sampleSpec selects the latest value of the channel across every series the source and filters keep.
// Without the tag selection the value comes from one group's series, which need not hold the latest point.
func sampleSpec(qm NominalQueryModel, dataType string) *computev1.ComputationSpec {
	var series *computev1.SeriesExpression
	if dataType != ChannelDataTypeStruct {
		series = wholeArraySeries(qm, dataType)
	} else {
		series = &computev1.SeriesExpression{Kind: &computev1.SeriesExpression_Structure{Structure: &computev1.StructExpression{
			Kind: &computev1.StructExpression_TagSelection{TagSelection: &computev1.StructTagSelectionExpression{
				Input: &computev1.StructExpression{Kind: &computev1.StructExpression_SeriesSelection{SeriesSelection: seriesSelection(qm)}},
				Keys:  noTagKeys(),
			}},
		}}}
	}
	return &computev1.ComputationSpec{Kind: &computev1.ComputationSpec_Selection{Selection: &computev1.ValueSelectionSpec{
		Kind: &computev1.ValueSelectionSpec_Point{Point: &computev1.SeriesPointSelection{
			Input:          series,
			Representation: computev1.ComputePointRepresentation_COMPUTE_POINT_REPRESENTATION_VALUE_SAMPLE,
			Position:       &computev1.SeriesPointSelection_Last{Last: &computev1.LastSelection{}},
		}},
	}}}
}

// readChannelSample reads the value sample a sample call returns. A range with no value comes back
// without a sample or with one at timestamp 0.
func readChannelSample(result *computev1.ComputationResult) (channelSampleResponse, error) {
	kind, ok := result.GetKind().(*computev1.ComputationResult_ValueSample)
	if !ok {
		return channelSampleResponse{}, fmt.Errorf("unexpected compute result %T", result.GetKind())
	}
	sample := kind.ValueSample.GetSample()
	at := sample.GetTimestamp()
	if sample == nil || (at.GetSeconds() == 0 && at.GetNanos() == 0) {
		return channelSampleResponse{}, nil
	}
	out := channelSampleResponse{Time: time.Unix(at.GetSeconds(), at.GetNanos()).UnixMilli()}
	switch v := sample.GetValue().GetKind().(type) {
	case *computev1.ComputeValue_Array:
		// The whole array has been decoded by now. Compute cannot return only an array's length, so
		// this cost is not capped.
		out.Length = new(len(v.Array.GetValues()))
	case *computev1.ComputeValue_Object:
		out.Value, out.Truncated = trimSample(objectValue(v.Object))
	default:
		return channelSampleResponse{}, fmt.Errorf("unexpected sample value %T", v)
	}
	return out, nil
}

// objectValue copies a struct value into the maps, slices and scalars that encoding/json writes.
func objectValue(o *computev1.StructuredObject) map[string]any {
	out := make(map[string]any, len(o.GetFields()))
	for k, v := range o.GetFields() {
		out[k] = fieldValue(v)
	}
	return out
}

func fieldValue(v *computev1.StructuredFieldValue) any {
	switch v := v.GetKind().(type) {
	case *computev1.StructuredFieldValue_Scalar:
		switch s := v.Scalar.GetKind().(type) {
		case *computev1.ScalarValue_StringValue:
			return s.StringValue
		case *computev1.ScalarValue_Float64Value:
			return s.Float64Value
		case *computev1.ScalarValue_Int64Value:
			return s.Int64Value
		}
	case *computev1.StructuredFieldValue_BooleanValue:
		return v.BooleanValue
	case *computev1.StructuredFieldValue_Uint64Value:
		return v.Uint64Value
	case *computev1.StructuredFieldValue_ArbitraryInteger:
		return json.Number(v.ArbitraryInteger.GetDecimal())
	case *computev1.StructuredFieldValue_Object:
		return objectValue(v.Object)
	case *computev1.StructuredFieldValue_Array:
		elements := make([]any, len(v.Array.GetValues()))
		for i, e := range v.Array.GetValues() {
			elements[i] = fieldValue(e)
		}
		return elements
	}
	return nil
}

// trimSample copies a struct value keeping the first sampleArrayLimit elements of each array and the first
// sampleValueLimit values, counting objects and arrays as values too, walking keys in sorted order. It reports
// whether anything was left out.
func trimSample(v any) (any, bool) {
	budget, truncated := sampleValueLimit, false
	var walk func(any) any
	walk = func(v any) any {
		budget--
		switch v := v.(type) {
		case map[string]any:
			out := make(map[string]any, len(v))
			for _, k := range slices.Sorted(maps.Keys(v)) {
				if budget == 0 {
					truncated = true
					break
				}
				out[k] = walk(v[k])
			}
			return out
		case []any:
			if len(v) > sampleArrayLimit {
				truncated, v = true, v[:sampleArrayLimit]
			}
			out := make([]any, 0, len(v))
			for _, e := range v {
				if budget == 0 {
					truncated = true
					break
				}
				out = append(out, walk(e))
			}
			return out
		default:
			return v
		}
	}
	return walk(v), truncated
}
