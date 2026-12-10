package plugin

import (
	"fmt"
	"testing"

	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
)

// splitBenchmarkResponse builds a split result of groups groups with rows points each, as a bucketed
// Arrow table with a dictionary tags column or as one LTTB response per group.
func splitBenchmarkResponse(shape string, groups, rows int) (computeapi.ComputeNodeResponse, NominalQueryModel) {
	qm := NominalQueryModel{Channel: "temp", SplitByTags: []string{"serial"}, Aggregations: []string{AggMean}}
	var times []int64
	for r := 0; r < rows; r++ {
		times = append(times, int64(r+1)*1000)
	}
	if shape == "lttb" {
		qm.Aggregations = []string{AggLTTB}
		var responses []computeapi.GroupedComputeNodeResponse
		for g := 0; g < groups; g++ {
			responses = append(responses, lttbGroup(map[string]string{"serial": fmt.Sprintf("SN%d", g)}, times, make([]float64, rows)))
		}
		return groupedArm(responses...), qm
	}
	return computeapi.NewComputeNodeResponseFromArrowBucketedNumeric(computeapi.ArrowPlot{ArrowBinary: splitBenchmarkTable(groups, rows)}), qm
}

// splitBenchmarkTable is a bucketed table of groups groups with rows rows each.
func splitBenchmarkTable(groups, rows int) []byte {
	var tags []string
	var times []int64
	var values []float64
	for g := 0; g < groups; g++ {
		for r := 0; r < rows; r++ {
			tags = append(tags, fmt.Sprintf(`{"serial":"SN%d"}`, g))
			times = append(times, int64(r+1)*1000)
			values = append(values, float64(r))
		}
	}
	return createTestArrowMultiAggGrouped(nil, times, map[string][]float64{"mean": values}, nil, &testGrouping{tags: tags, dictionary: true})
}

// BenchmarkSplitQuery times the transform of a split result into frames.
func BenchmarkSplitQuery(b *testing.B) {
	for _, shape := range []string{"bucketed", "lttb"} {
		for _, c := range []struct{ groups, rows int }{{50, 1000}, {500, 1000}, {5000, 100}, {100000, 2}} {
			response, qm := splitBenchmarkResponse(shape, c.groups, c.rows)
			result := arrowResult(response)
			exec := newTestQueryExecution(&Datasource{}, nil)
			b.Run(fmt.Sprintf("%s/groups=%d", shape, c.groups), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if resp := exec.transformBatchResult(result, qm); resp.Error != nil {
						b.Fatal(resp.Error)
					}
				}
			})
		}
	}
}
