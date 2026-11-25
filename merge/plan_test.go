package merge

import (
	"testing"

	"sortferry/publish"
	"sortferry/runwriter"
	"sortferry/stableorder"
)

func TestPlanChargesAllPhysicalEnvelopes(t *testing.T) {
	var leaves []publish.Leaf
	job := publish.Build{ID: 4, Lane: "lane", PageRows: 2, Route: publish.Segmented, ExpectedRows: 5}
	for i := int64(1); i <= 5; i++ {
		leaves = append(leaves, publish.Leaf{ID: i, Run: runwriter.Descriptor{
			Object: runwriter.Object{Bytes: 50}, Bounds: stableorder.Bounds{Count: 1},
		}})
		job.Leaves = append(job.Leaves, i)
	}
	plan, err := Calculate(job, leaves)
	if err != nil {
		t.Fatal(err)
	}
	if plan.StageCount != 3 || plan.PageCount != 3 || plan.PageBytes != 210 || plan.SourceBytes != 250 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if plan.Tasks[2].Name != "segmented-join" || plan.Tasks[2].WriteBytes != 170 {
		t.Fatalf("unexpected join: %+v", plan.Tasks)
	}
}
