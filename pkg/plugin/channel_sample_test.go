package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	computev1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/compute/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

// callChannelSample posts body to the channel sample route with compute answering every input with
// answer, or failing the call with err.
func callChannelSample(t *testing.T, body any, answer *computev1.ComputationOutcomeWithUnits, err error) (*backend.CallResourceResponse, *fakeComputeService, *mockComputeService) {
	t.Helper()
	service := &fakeComputeService{answer: func(context.Context, *computev1.ExecutionInput) *computev1.ComputationOutcomeWithUnits { return answer }}
	if err != nil {
		service.fail = failTimes(0, err)
	}
	conjure := &mockComputeService{}
	ds := withComputeService(t, withCatalog(&Datasource{settings: testDatasourceSettings(), computeService: conjure, kill: killCoalescer{interval: time.Millisecond}}), service)
	resp := callResourceAndCapture(t, ds, &backend.CallResourceRequest{Path: "channel-sample", Method: http.MethodPost, Body: mustMarshal(body)})
	return resp, service, conjure
}

// sampleValue decodes a ComputeValue from protojson.
func sampleValue(t *testing.T, value string) *computev1.ComputeValue {
	t.Helper()
	v := &computev1.ComputeValue{}
	if err := protojson.Unmarshal([]byte(value), v); err != nil {
		t.Fatal(err)
	}
	return v
}

func sameJSON(t *testing.T, got, want []byte) bool {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(want, &w); err != nil {
		t.Fatal(err)
	}
	return reflect.DeepEqual(g, w)
}

func TestChannelSampleRequest(t *testing.T) {
	const fromMs, toMs = 1_700_000_000_000, 1_700_000_060_500
	site := TagFilter{Key: "site", Operator: tagOpIn, Values: []string{"a"}}
	unfinished := TagFilter{Key: "unit", Operator: tagOpIn}
	tests := []struct {
		name     string
		source   tagSearchSource
		dataType string
		// series is the expected series around the selection, with %s for it.
		series string
		want   NominalQueryModel
	}{
		{
			"struct on a dataset", tagSearchSource{DatasetRid: "ri.catalog.main.dataset.1"}, "struct",
			`{"structure":{"tagSelection":{"input":{"seriesSelection":%s},"keys":{"keys":{"literal":{}}}}}}`,
			NominalQueryModel{DatasetRid: "ri.catalog.main.dataset.1", TagFilters: []TagFilter{site}},
		},
		{
			"numeric array on an asset", tagSearchSource{AssetRid: "ri.scout.main.asset.1", DataScopeName: "primary"}, "double_array",
			`{"array":{"numeric":{"tagSelection":{"input":{"seriesSelection":%s},"keys":{"keys":{"literal":{}}}}}}}`,
			NominalQueryModel{AssetRid: "ri.scout.main.asset.1", DataScopeName: "primary", TagFilters: []TagFilter{site}},
		},
		{
			"string array on a run", tagSearchSource{RunRid: "ri.scout.main.run.1", DataScopeName: "primary"}, "string_array",
			`{"array":{"categorical":{"tagSelection":{"input":{"seriesSelection":%s},"keys":{"keys":{"literal":{}}}}}}}`,
			NominalQueryModel{RunRid: "ri.scout.main.run.1", DataScopeName: "primary", TagFilters: []TagFilter{site}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := channelSampleRequest{Source: tt.source, Channel: "pose", ChannelDataType: tt.dataType, TagFilters: []TagFilter{site, unfinished}, From: fromMs, To: toMs}
			resp, service, _ := callChannelSample(t, body, sampleOutcome(0, sampleValue(t, `{"object":{}}`)), nil)
			samples, _ := service.inputs()
			if resp.Status != http.StatusOK || len(samples) != 1 {
				t.Fatalf("status = %d, compute calls = %d; want 200 after one call", resp.Status, len(samples))
			}
			in := samples[0]
			sel := fmt.Sprintf(`{"name":{"literal":"pose"},"dataset":%s}`, protojson.Format(grpcDataset(tt.want)))
			want := fmt.Sprintf(`{"selection":{"point":{"input":%s,"representation":"COMPUTE_POINT_REPRESENTATION_VALUE_SAMPLE","last":{}}}}`, fmt.Sprintf(tt.series, sel))
			if !sameProto(t, in.GetComputation(), want) {
				t.Errorf("computation = %s\nwant %s", protojson.Format(in.GetComputation()), want)
			}
			start, end := in.GetStart(), in.GetEnd()
			if time.Unix(start.GetSeconds(), start.GetNanos()).UnixMilli() != fromMs || time.Unix(end.GetSeconds(), end.GetNanos()).UnixMilli() != toMs || in.GetRequestId() == "" {
				t.Errorf("start = %v, end = %v, request id = %q; want the request's range and an id", start, end, in.GetRequestId())
			}
		})
	}
}

func TestChannelSampleResponse(t *testing.T) {
	long := make([]string, 40)
	for i := range long {
		long[i] = fmt.Sprintf(`{"scalar":{"int64Value":"%d"}}`, i)
	}
	tests := []struct {
		name, dataType, value string
		seconds               int64
		want                  string
	}{
		{
			"struct", "struct", `{"object":{"fields":{"meta":{"object":{"fields":{"span":{"object":{"fields":{"max":{"scalar":{"float64Value":71.1}}}}}}}},` +
				`"name":{"scalar":{"stringValue":"tango"}},"ok":{"booleanValue":true},"none":{"nullValue":"NULL_VALUE"},` +
				`"values":{"array":{"values":[{"scalar":{"int64Value":"20"}},{"scalar":{"float64Value":20.5}}]}},` +
				`"big":{"uint64Value":"18446744073709551615"},"huge":{"arbitraryInteger":{"decimal":"123456789012345678901234567890"}}}}}`,
			1796940628, `{"time":1796940628000,"value":{"meta":{"span":{"max":71.1}},"name":"tango","ok":true,"none":null,"values":[20,20.5],` +
				`"big":18446744073709551615,"huge":123456789012345678901234567890}}`,
		},
		{
			"long array in a struct", "struct", `{"object":{"fields":{"values":{"array":{"values":[` + strings.Join(long, ",") + `]}}}}}`,
			1, `{"time":1000,"value":{"values":[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]},"truncated":true}`,
		},
		{
			"array", "string_array", `{"array":{"values":[{"value":{"scalar":{"stringValue":"a"}}},{"nullValue":"NULL_VALUE"}]}}`,
			1, `{"time":1000,"length":2}`,
		},
		{"empty array", "double_array", `{"array":{}}`, 1, `{"time":1000,"length":0}`},
		{"no value in the range", "struct", `{"object":{}}`, 0, `{}`},
		{"no array in the range", "double_array", `{"array":{}}`, 0, `{}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := channelSampleRequest{Source: tagSearchSource{DatasetRid: "ri.catalog.main.dataset.1"}, Channel: "pose", ChannelDataType: tt.dataType, From: 1, To: 2}
			resp, _, _ := callChannelSample(t, body, sampleOutcome(tt.seconds, sampleValue(t, tt.value)), nil)
			if resp.Status != http.StatusOK || !sameJSON(t, resp.Body, []byte(tt.want)) {
				t.Errorf("status = %d, body = %s; want 200 and %s", resp.Status, resp.Body, tt.want)
			}
		})
	}
	t.Run("no sample", func(t *testing.T) {
		body := channelSampleRequest{Source: tagSearchSource{DatasetRid: "ri.catalog.main.dataset.1"}, Channel: "pose", ChannelDataType: "struct", From: 1, To: 2}
		empty := success(&computev1.ComputationResult{Kind: &computev1.ComputationResult_ValueSample{ValueSample: &computev1.OptionalValueSampleResult{}}})
		if resp, _, _ := callChannelSample(t, body, empty, nil); resp.Status != http.StatusOK || string(resp.Body) != "{}" {
			t.Errorf("status = %d, body = %s; want 200 and no value", resp.Status, resp.Body)
		}
	})
}

func TestTrimSampleValueLimit(t *testing.T) {
	// 70 groups of 16 numbers is 1120 leaves and 72 objects and arrays.
	groups := map[string]any{}
	for i := range 70 {
		values := make([]any, 16)
		for j := range values {
			values[j] = json.Number(fmt.Sprint(j))
		}
		groups[fmt.Sprintf("g%02d", i)] = values
	}
	trimmed, truncated := trimSample(map[string]any{"groups": groups})
	values := 0
	var count func(any)
	count = func(v any) {
		values++
		switch v := v.(type) {
		case map[string]any:
			for _, e := range v {
				count(e)
			}
		case []any:
			for _, e := range v {
				count(e)
			}
		}
	}
	count(trimmed)
	if values != sampleValueLimit || !truncated {
		t.Errorf("values = %d, truncated = %v; want %d and true", values, truncated, sampleValueLimit)
	}

	// Empty objects count too, so a value made only of them is still cut.
	empties := map[string]any{}
	for i := range 2 * sampleValueLimit {
		empties[fmt.Sprint(i)] = map[string]any{}
	}
	if got, truncated := trimSample(empties); len(got.(map[string]any)) != sampleValueLimit-1 || !truncated {
		t.Errorf("kept %d empty objects, truncated = %v; want %d and true", len(got.(map[string]any)), truncated, sampleValueLimit-1)
	}

	small := map[string]any{"a": []any{json.Number("1")}, "b": map[string]any{"c": "x"}}
	if got, truncated := trimSample(small); !reflect.DeepEqual(got, small) || truncated {
		t.Errorf("trimSample(small) = %v, %v; want it unchanged", got, truncated)
	}
}

func TestChannelSampleRejectedRequests(t *testing.T) {
	dataset := tagSearchSource{DatasetRid: "ri.catalog.main.dataset.1"}
	valid := channelSampleRequest{Source: dataset, Channel: "pose", ChannelDataType: "struct", From: 1, To: 2}
	with := func(edit func(*channelSampleRequest)) channelSampleRequest {
		r := valid
		edit(&r)
		return r
	}
	tests := []struct {
		name       string
		body       channelSampleRequest
		wantStatus int
	}{
		{"no source", with(func(r *channelSampleRequest) { r.Source = tagSearchSource{} }), http.StatusBadRequest},
		{"asset without a scope", with(func(r *channelSampleRequest) { r.Source = tagSearchSource{AssetRid: "ri.scout.main.asset.1"} }), http.StatusBadRequest},
		{"no channel", with(func(r *channelSampleRequest) { r.Channel = "" }), http.StatusBadRequest},
		{"empty range", with(func(r *channelSampleRequest) { r.From = 2 }), http.StatusBadRequest},
		{"numeric channel", with(func(r *channelSampleRequest) { r.ChannelDataType = "numeric" }), http.StatusBadRequest},
		{"leftover variable", with(func(r *channelSampleRequest) { r.Source = tagSearchSource{DatasetRid: "$dataset"} }), http.StatusBadRequest},
		{"rows with no common value", with(func(r *channelSampleRequest) {
			r.TagFilters = []TagFilter{{"site", tagOpIn, []string{"a"}}, {"site", tagOpIn, []string{"b"}}}
		}), http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, service, _ := callChannelSample(t, tt.body, nil, nil)
			if samples, _ := service.inputs(); resp.Status != tt.wantStatus || len(samples) != 0 {
				t.Errorf("status = %d, compute calls = %d; want %d with no call", resp.Status, len(samples), tt.wantStatus)
			}
			if tt.wantStatus == http.StatusOK && string(resp.Body) != "{}" {
				t.Errorf("body = %s, want no value", resp.Body)
			}
		})
	}
}

func TestChannelSampleErrors(t *testing.T) {
	tests := []struct {
		name        string
		failure     *computev1.ComputationOutcomeWithUnits
		err         error
		wantStatus  int
		wantMessage string
		// wantKill is true when Nominal did not answer, so the call may still be running there.
		wantKill bool
	}{
		{"deadline", nil, status.Error(codes.DeadlineExceeded, "deadline"), http.StatusGatewayTimeout, "Loading a sample timed out after 30s. Narrow the time range.", true},
		{"throttled", nil, status.Error(codes.ResourceExhausted, "read quota exceeded"), http.StatusTooManyRequests, "read quota", false},
		{"unavailable", nil, status.Error(codes.Unavailable, "draining"), http.StatusServiceUnavailable, "Loading a sample failed: Nominal is busy. Retry shortly.", false},
		{"signed out", nil, status.Error(codes.Unauthenticated, "expired"), http.StatusUnauthorized, "Loading a sample failed: Unauthenticated expired", false},
		{"read quota", failureOutcome(429, "ReadQuotaExceeded"), nil, http.StatusTooManyRequests, "read quota", false},
		{"unknown channel", failureOutcome(400, "LogicalSeries:UnableToResolve"), nil, http.StatusBadRequest, "UnableToResolve", false},
		{"wrong channel type", failureOutcome(400, "Compute:ChannelHasWrongType"), nil, http.StatusBadRequest,
			"Channel `pose` is not a struct channel. Re-select the channel to update its type.", false},
		{"unexpected result", success(&computev1.ComputationResult{}), nil, http.StatusBadGateway, "Loading a sample failed: unexpected compute result", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := channelSampleRequest{Source: tagSearchSource{DatasetRid: "ri.catalog.main.dataset.1"}, Channel: "pose", ChannelDataType: "struct", From: 1, To: 2}
			resp, service, conjure := callChannelSample(t, body, tt.failure, tt.err)
			var got struct{ Error string }
			if err := json.Unmarshal(resp.Body, &got); err != nil {
				t.Fatal(err)
			}
			if resp.Status != tt.wantStatus || !strings.Contains(got.Error, tt.wantMessage) {
				t.Errorf("status = %d, error = %q; want %d with %q", resp.Status, got.Error, tt.wantStatus, tt.wantMessage)
			}
			assertKill(t, conjure, tt.wantKill, func() string {
				samples, _ := service.inputs()
				return samples[0].GetRequestId()
			})
		})
	}
}
