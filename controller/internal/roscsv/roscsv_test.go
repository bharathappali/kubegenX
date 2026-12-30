package roscsv

import (
	"context"
	"encoding/csv"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bharathappali/kubegenx/internal/planner"
	"github.com/bharathappali/kubegenx/internal/samples"
	"github.com/bharathappali/kubegenx/internal/sampletest"
)

// The operator's header lines, verbatim.
const (
	wantContainerHeader = `report_period_start,report_period_end,interval_start,interval_end,container_name,pod,owner_name,owner_kind,workload,workload_type,namespace,image_name,node,resource_id,cpu_request_container_avg,cpu_request_container_sum,cpu_limit_container_avg,cpu_limit_container_sum,cpu_usage_container_avg,cpu_usage_container_min,cpu_usage_container_max,cpu_usage_container_sum,cpu_throttle_container_avg,cpu_throttle_container_max,cpu_throttle_container_min,cpu_throttle_container_sum,memory_request_container_avg,memory_request_container_sum,memory_limit_container_avg,memory_limit_container_sum,memory_usage_container_avg,memory_usage_container_min,memory_usage_container_max,memory_usage_container_sum,memory_rss_usage_container_avg,memory_rss_usage_container_min,memory_rss_usage_container_max,memory_rss_usage_container_sum,accelerator_model_name,accelerator_profile_name,accelerator_core_usage_percentage_min,accelerator_core_usage_percentage_max,accelerator_core_usage_percentage_avg,accelerator_memory_copy_percentage_min,accelerator_memory_copy_percentage_max,accelerator_memory_copy_percentage_avg,accelerator_frame_buffer_usage_min,accelerator_frame_buffer_usage_max,accelerator_frame_buffer_usage_avg`
	wantNamespaceHeader = `report_period_start,report_period_end,interval_start,interval_end,namespace,cpu_request_namespace_sum,cpu_limit_namespace_sum,cpu_usage_namespace_avg,cpu_usage_namespace_max,cpu_usage_namespace_min,cpu_throttle_namespace_avg,cpu_throttle_namespace_max,cpu_throttle_namespace_min,memory_request_namespace_sum,memory_limit_namespace_sum,memory_usage_namespace_avg,memory_usage_namespace_max,memory_usage_namespace_min,memory_rss_usage_namespace_avg,memory_rss_usage_namespace_max,memory_rss_usage_namespace_min,namespace_running_pods_max,namespace_running_pods_avg,namespace_total_pods_max,namespace_total_pods_avg`
)

var (
	timeCell = regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} \+0000 UTC$`)
	numCell  = regexp.MustCompile(`^(-?\d+\.\d{6})?$`)
	textCols = map[string]bool{
		"container_name": true, "pod": true, "owner_name": true, "owner_kind": true, "workload": true,
		"workload_type": true, "namespace": true, "image_name": true, "node": true, "resource_id": true,
		"accelerator_model_name": true, "accelerator_profile_name": true,
	}
)

func checkFormat(t *testing.T, header, rec []string) {
	t.Helper()
	if len(rec) != len(header) {
		t.Fatalf("%d columns, want %d: %v", len(rec), len(header), rec)
	}
	for i, name := range header {
		switch {
		case i < 4:
			if !timeCell.MatchString(rec[i]) {
				t.Fatalf("%s = %q", name, rec[i])
			}
			if _, err := time.Parse("2006-01-02 15:04:05 -0700 MST", rec[i]); err != nil {
				t.Fatal(err)
			}
		case !textCols[name] && !numCell.MatchString(rec[i]):
			t.Fatalf("%s = %q", name, rec[i])
		}
	}
}

func TestHeaders(t *testing.T) {
	for typ, want := range map[string]struct {
		line string
		n    int
	}{TypeContainer: {wantContainerHeader, 49}, TypeNamespace: {wantNamespaceHeader, 25}} {
		got := Header(typ)
		if len(got) != want.n || strings.Join(got, ",") != want.line {
			t.Errorf("%s header has %d columns: %v", typ, len(got), got)
		}
	}
}

// The golden files are the first lines of the operator's own expected reports.
func TestOperatorGoldenFormat(t *testing.T) {
	for _, typ := range []string{TypeContainer, TypeNamespace} {
		raw, err := os.ReadFile(filepath.Join("testdata", FileName(typ, "202011")))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), "\r") {
			t.Fatal("golden file has CR line endings")
		}
		lines := strings.SplitN(string(raw), "\n", 2)
		if lines[0] != strings.Join(Header(typ), ",") {
			t.Fatalf("%s header differs from the operator:\n%s", typ, lines[0])
		}
		golden, err := csv.NewReader(strings.NewReader(string(raw))).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		for _, rec := range golden[1:] {
			checkFormat(t, golden[0], rec)
		}
		// The first window of 2020-11-06 18:00 prints the same four dates.
		at := Slot{Start: time.Date(2020, 11, 6, 18, 0, 0, 0, time.UTC)}
		if got := strings.Join(at.dates(), ","); got != strings.Join(golden[1][:4], ",") {
			t.Fatalf("dates %s, golden %v", got, golden[1][:4])
		}
	}
}

func TestDatesAcrossYearEnd(t *testing.T) {
	ist := time.FixedZone("IST", 5*3600+1800)
	got := Slot{Start: time.Date(2027, 1, 1, 5, 15, 0, 0, ist)}.dates() // 2026-12-31 23:45 UTC
	want := []string{
		"2026-12-01 00:00:00 +0000 UTC", "2027-01-01 00:00:00 +0000 UTC",
		"2026-12-31 23:45:01 +0000 UTC", "2027-01-01 00:00:00 +0000 UTC",
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("got %v", got)
	}
}

func TestNumbers(t *testing.T) {
	for v, want := range map[float64]string{0: "0.000000", 0.5: "0.500000", 20971520: "20971520.000000", 1: "1.000000"} {
		if got := num(v); got != want {
			t.Errorf("num(%v) = %s", v, got)
		}
	}
}

func TestArchiveNames(t *testing.T) {
	at := time.Date(2026, 12, 30, 3, 15, 0, 123456000, time.UTC)
	if got := ArchiveName(at); got != "20261230T031500_123456-cost-mgmt.tar.gz" {
		t.Error(got)
	}
	if got := UploadName(FileName(TypeContainer, "202610"), 0); got != "ros-openshift-container-202610.0.csv" {
		t.Error(got)
	}
}

var origin = time.Date(2026, 10, 5, 0, 0, 0, 0, time.UTC)

const core = 300 * 1_000_000 // microseconds of one core over one 5 minute step

// fixture is 13 five-minute steps in chunks of 6, so 4 whole windows and a
// partial one. "web" has two replicas and restarts one at step 4. "pg" has
// no requests or limits and carries the GPU.
func fixture(t *testing.T) (*planner.Plan, string) {
	t.Helper()
	dir := t.TempDir()
	plan := &planner.Plan{
		StepSeconds: 300, Steps: 13, ChunkSamples: 6, Chunks: 3,
		Namespaces: []planner.Namespace{{ID: 0, Name: "shop"}, {ID: 1, Name: "data"}},
		Workloads: []planner.Workload{
			{ID: 0, NamespaceID: 0, Kind: "Deployment", Name: "web", RSHash: "5d8f7c9b4", Replicas: 2},
			{ID: 1, NamespaceID: 1, Kind: "StatefulSet", Name: "pg", RSHash: "unused", Replicas: 1},
		},
		Pods: []planner.Pod{
			{ID: 0, WorkloadID: 0, Name: "web-5d8f7c9b4-aaaaa", Node: "n1"},
			{ID: 1, WorkloadID: 0, Name: "web-5d8f7c9b4-bbbbb", Node: "n2"},
			{ID: 2, WorkloadID: 1, Name: "pg-0", Node: "n3"},
		},
		Containers: []planner.Container{
			{ID: 10, PodID: 0, WorkloadID: 0, Name: "app", Image: "img/app", CPUReqMilli: 100, CPULimitMilli: 500, MemReqBytes: 1024, MemLimitBytes: 4096},
			{ID: 11, PodID: 1, WorkloadID: 0, Name: "app", Image: "img/app", CPUReqMilli: 100, CPULimitMilli: 500, MemReqBytes: 1024, MemLimitBytes: 4096},
			{ID: 12, PodID: 2, WorkloadID: 1, Name: "db", Image: "img/db"},
		},
		GPUs: []planner.GPUEntity{{ID: 5, ContainerID: 12, WorkloadID: 1, Model: "NVIDIA A100-SXM4-40GB", MIGProfile: "3g.20gb"}},
	}
	for chunk := 0; chunk < 3; chunk++ {
		plan.Items = append(plan.Items,
			planner.WorkItem{Index: 0, WlLo: 0, WlHi: 1, Chunk: chunk},
			planner.WorkItem{Index: 1, WlLo: 1, WlHi: 2, Chunk: chunk})
	}
	web := []float64{0.1, 0.2, 0.3, 0.4, 0, 0.2, 0.1, 0.1, 0.1, 0.7, 0.8, 0.9, 9}
	var total, throttled [13]int64
	var life [13]uint8
	var sum, thr int64
	for s, v := range web {
		if s == 4 {
			sum, thr = 50_000, 0
		} else {
			sum += int64(v * core)
		}
		if s == 1 {
			thr += 0.03 * core
		}
		if s >= 4 {
			life[s] = 1
		}
		total[s], throttled[s] = sum, thr
	}
	for chunk := 0; chunk < 3; chunk++ {
		var cpu [2][]samples.CPURow
		var mem [2][]samples.MemRow
		var gpu []samples.GPURow
		for _, id := range []uint32{10, 11, 12} {
			item := int(id / 12)
			for s := chunk * 6; s < min(chunk*6+6, 13); s++ {
				c := samples.CPURow{CtrID: id, StepIdx: uint32(s), UsageUs: int64(s+1) * core / 2}
				if id == 10 {
					c.UsageUs, c.ThrottledUs, c.LifeSeq = total[s], throttled[s], life[s]
				}
				cpu[item] = append(cpu[item], c)
				mem[item] = append(mem[item], samples.MemRow{CtrID: id, StepIdx: uint32(s), WsBytes: int64(1000*(s%3+1)) * int64(id-9), RssBytes: 500})
			}
		}
		for s := chunk * 6; s < min(chunk*6+6, 13); s++ {
			gpu = append(gpu, samples.GPURow{GPUEntID: 5, StepIdx: uint32(s), Util: uint8(10 * (s%3 + 1)), MemCopy: 7, FBUsed: 2})
		}
		for item := 0; item < 2; item++ {
			var g []samples.GPURow
			if item == 1 {
				g = gpu
			}
			if err := sampletest.WriteItem(dir, chunk, item, cpu[item], mem[item], g); err != nil {
				t.Fatal(err)
			}
		}
	}
	return plan, dir
}

func options(typ string) Options {
	return Options{Type: typ, Origin: origin, From: origin, To: origin.Add(65 * time.Minute)}
}

// run returns every row as column name to value.
func run(t *testing.T, plan *planner.Plan, dir string, o Options) []map[string]string {
	t.Helper()
	e, err := New(plan, dir, o)
	if err != nil {
		t.Fatal(err)
	}
	return collect(t, e)
}

func collect(t *testing.T, e *Exporter) []map[string]string {
	t.Helper()
	header := Header(e.Type())
	var out []map[string]string
	if err := e.Run(context.Background(), func(_ Slot, rec []string) error {
		checkFormat(t, header, rec)
		m := map[string]string{}
		for i, name := range header {
			m[name] = rec[i]
		}
		out = append(out, m)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func expect(t *testing.T, row map[string]string, want map[string]string) {
	t.Helper()
	for k, v := range want {
		if got, ok := row[k]; !ok || got != v {
			t.Errorf("%s = %q, want %q", k, got, v)
		}
	}
}

func TestContainerRows(t *testing.T) {
	plan, dir := fixture(t)
	rows := run(t, plan, dir, options(TypeContainer))
	if len(rows) != 4*3 {
		t.Fatalf("%d rows, want 4 windows of 3 containers", len(rows))
	}
	expect(t, rows[0], map[string]string{
		"report_period_start": "2026-10-01 00:00:00 +0000 UTC", "report_period_end": "2026-11-01 00:00:00 +0000 UTC",
		"interval_start": "2026-10-05 00:00:01 +0000 UTC", "interval_end": "2026-10-05 00:15:00 +0000 UTC",
		"container_name": "app", "pod": "web-5d8f7c9b4-aaaaa", "owner_name": "web-5d8f7c9b4", "owner_kind": "ReplicaSet",
		"workload": "web", "workload_type": "deployment", "namespace": "shop", "image_name": "img/app", "node": "n1", "resource_id": "",
		"cpu_request_container_avg": "0.100000", "cpu_request_container_sum": "0.100000", "cpu_limit_container_avg": "0.500000", "cpu_limit_container_sum": "0.500000",
		"cpu_usage_container_avg": "0.200000", "cpu_usage_container_min": "0.100000", "cpu_usage_container_max": "0.300000", "cpu_usage_container_sum": "0.200000",
		"cpu_throttle_container_avg": "0.010000", "cpu_throttle_container_max": "0.030000", "cpu_throttle_container_min": "0.000000", "cpu_throttle_container_sum": "0.010000",
		"memory_request_container_avg": "1024.000000", "memory_limit_container_sum": "4096.000000",
		"memory_usage_container_avg": "2000.000000", "memory_usage_container_min": "1000.000000", "memory_usage_container_max": "3000.000000", "memory_usage_container_sum": "2000.000000",
		"memory_rss_usage_container_avg": "500.000000", "memory_rss_usage_container_sum": "500.000000",
		"accelerator_model_name": "", "accelerator_core_usage_percentage_avg": "", "accelerator_frame_buffer_usage_max": "",
	})
	expect(t, rows[2], map[string]string{
		"pod": "pg-0", "owner_name": "pg", "owner_kind": "StatefulSet", "workload": "pg", "workload_type": "statefulset",
		"cpu_request_container_avg": "", "cpu_request_container_sum": "", "cpu_limit_container_avg": "", "memory_request_container_avg": "", "memory_limit_container_sum": "",
		"accelerator_model_name": "NVIDIA A100-SXM4-40GB", "accelerator_profile_name": "3g.20gb",
		"accelerator_core_usage_percentage_min": "10.000000", "accelerator_core_usage_percentage_max": "30.000000", "accelerator_core_usage_percentage_avg": "20.000000",
		"accelerator_memory_copy_percentage_avg": "7.000000", "accelerator_frame_buffer_usage_max": "2097152.000000",
	})
	// Step 4 is a restart: the counter starts again at 50 ms.
	expect(t, rows[3], map[string]string{
		"interval_start": "2026-10-05 00:15:01 +0000 UTC", "cpu_usage_container_min": "0.000167", "cpu_usage_container_max": "0.400000", "cpu_usage_container_avg": "0.200056",
		"cpu_throttle_container_max": "0.000000",
	})
	// Window 2 starts a chunk, so its first delta needs the previous file.
	expect(t, rows[6], map[string]string{"cpu_usage_container_avg": "0.100000", "cpu_usage_container_max": "0.100000"})
	for _, r := range rows {
		for _, m := range []string{"cpu_usage", "cpu_throttle", "memory_usage", "memory_rss_usage", "cpu_request", "memory_limit"} {
			if r[m+"_container_avg"] != r[m+"_container_sum"] {
				t.Errorf("%s avg and sum differ on a pod row: %v", m, r)
			}
		}
	}
}

func TestRangeStartsInsideTheData(t *testing.T) {
	plan, dir := fixture(t)
	all := run(t, plan, dir, options(TypeContainer))
	for k := 1; k < 4; k++ { // window 2 begins at a chunk boundary, 1 and 3 do not
		o := options(TypeContainer)
		o.From = origin.Add(time.Duration(k)*15*time.Minute - time.Minute)
		got := run(t, plan, dir, o)
		if len(got) != len(all)-3*k {
			t.Fatalf("from window %d: %d rows", k, len(got))
		}
		for i := range got {
			expect(t, got[i], all[3*k+i])
		}
	}
}

func TestNamespaceRows(t *testing.T) {
	plan, dir := fixture(t)
	rows := run(t, plan, dir, options(TypeNamespace))
	if len(rows) != 4*2 {
		t.Fatalf("%d rows", len(rows))
	}
	// Per step, web is 0.1/0.2/0.3 plus a steady 0.5.
	expect(t, rows[0], map[string]string{
		"namespace": "shop", "cpu_request_namespace_sum": "0.200000", "cpu_limit_namespace_sum": "1.000000",
		"cpu_usage_namespace_avg": "0.700000", "cpu_usage_namespace_max": "0.800000", "cpu_usage_namespace_min": "0.600000",
		"cpu_throttle_namespace_max":   "0.030000",
		"memory_request_namespace_sum": "2048.000000", "memory_limit_namespace_sum": "8192.000000",
		"memory_usage_namespace_avg": "6000.000000", "memory_usage_namespace_max": "9000.000000", "memory_usage_namespace_min": "3000.000000",
		"memory_rss_usage_namespace_avg": "1000.000000",
		"namespace_running_pods_max":     "2.000000", "namespace_running_pods_avg": "2.000000", "namespace_total_pods_max": "2.000000", "namespace_total_pods_avg": "2.000000",
	})
	expect(t, rows[1], map[string]string{"namespace": "data", "cpu_request_namespace_sum": "0.000000", "namespace_total_pods_max": "1.000000"})
}

func TestWorkloadGranularity(t *testing.T) {
	plan, dir := fixture(t)
	o := options(TypeContainer)
	o.Granularity = GranularityWorkload
	rows := run(t, plan, dir, o)
	if len(rows) != 4*2 {
		t.Fatalf("%d rows", len(rows))
	}
	expect(t, rows[0], map[string]string{
		"pod": "", "node": "", "owner_kind": "ReplicaSet", "workload": "web",
		"cpu_usage_container_avg": "0.350000", "cpu_usage_container_sum": "0.700000", "cpu_usage_container_min": "0.100000", "cpu_usage_container_max": "0.500000",
		"cpu_request_container_avg": "0.100000", "cpu_request_container_sum": "0.200000",
	})
}

func TestFiltersAndRefusals(t *testing.T) {
	plan, dir := fixture(t)
	o := options(TypeContainer)
	o.Namespaces = []string{"data"}
	for _, r := range run(t, plan, dir, o) {
		expect(t, r, map[string]string{"namespace": "data"})
	}
	o.Namespaces, o.Workload = nil, "web"
	if rows := run(t, plan, dir, o); len(rows) != 8 {
		t.Fatalf("%d rows for one workload", len(rows))
	}
	for name, c := range map[string]struct {
		status int
		edit   func(*Options, *planner.Plan)
	}{
		"type":                         {400, func(o *Options, _ *planner.Plan) { o.Type = "node" }},
		"granularity":                  {400, func(o *Options, _ *planner.Plan) { o.Granularity = "day" }},
		"workload with namespace type": {400, func(o *Options, _ *planner.Plan) { o.Type, o.Workload = TypeNamespace, "web" }},
		"unknown namespace":            {404, func(o *Options, _ *planner.Plan) { o.Namespaces = []string{"nope"} }},
		"unknown workload":             {404, func(o *Options, _ *planner.Plan) { o.Workload = "nope" }},
		"short range":                  {400, func(o *Options, _ *planner.Plan) { o.To = origin.Add(14 * time.Minute) }},
		"7m step":                      {400, func(_ *Options, p *planner.Plan) { p.StepSeconds = 420 }},
		"1h step":                      {400, func(_ *Options, p *planner.Plan) { p.StepSeconds = 3600 }},
	} {
		o, p := options(TypeContainer), *plan
		c.edit(&o, &p)
		_, err := New(&p, dir, o)
		var refused *Error
		if !errors.As(err, &refused) || refused.Status != c.status {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestHeadMatchesTheFullReport(t *testing.T) {
	plan, dir := fixture(t)
	for _, typ := range []string{TypeContainer, TypeNamespace} {
		e, err := New(plan, dir, options(typ))
		if err != nil {
			t.Fatal(err)
		}
		all := collect(t, e)
		for _, n := range []int{1, 2, 5} {
			head := collect(t, e.Head(n))
			if len(head) < n {
				t.Fatalf("%s head(%d) has %d rows", typ, n, len(head))
			}
			for i := 0; i < n; i++ {
				expect(t, head[i], all[i])
			}
		}
	}
}

func TestMonthsSplitFiles(t *testing.T) {
	plan, dir := fixture(t)
	start := time.Date(2026, 12, 31, 23, 30, 0, 0, time.UTC)
	e, err := New(plan, dir, Options{Type: TypeNamespace, Origin: start, From: start, To: start.Add(65 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	files := e.Files()
	if len(files) != 2 || files[0].Name != "ros-openshift-namespace-202612.csv" || files[1].Name != "ros-openshift-namespace-202701.csv" || files[0].Rows != 4 || files[1].Rows != 4 {
		t.Fatalf("files %+v", files)
	}
	rows := collect(t, e)
	expect(t, rows[3], map[string]string{"report_period_start": "2026-12-01 00:00:00 +0000 UTC", "report_period_end": "2027-01-01 00:00:00 +0000 UTC"})
	expect(t, rows[4], map[string]string{"report_period_start": "2027-01-01 00:00:00 +0000 UTC", "interval_start": "2027-01-01 00:00:01 +0000 UTC"})
}

func TestMissingSamples(t *testing.T) {
	plan, dir := fixture(t)
	// A planned file that is gone is an error, not a shorter report.
	if err := os.Remove(samples.ItemFile(dir, "memory", 1, 1)); err != nil {
		t.Fatal(err)
	}
	e, err := New(plan, dir, options(TypeContainer))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Run(context.Background(), func(Slot, []string) error { return nil }); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("got %v", err)
	}
	// A container with no samples in its files has no rows.
	plan, dir = fixture(t)
	plan.Containers = append(plan.Containers, planner.Container{ID: 13, PodID: 2, WorkloadID: 1, Name: "quiet"})
	if rows := run(t, plan, dir, options(TypeContainer)); len(rows) != 12 {
		t.Fatalf("%d rows", len(rows))
	}
}

// ROS-OCP (ros-ocp-backend 0c7c5b8) rejects a file without these columns, and
// drops rows its filters do not accept.
func TestROSAcceptsEveryRow(t *testing.T) {
	plan, dir := fixture(t)
	optional := map[string]bool{"cpu_throttle_container_min": true}
	for _, name := range Header(TypeContainer) {
		if strings.HasPrefix(name, "accelerator_") {
			optional[name] = true
		}
	}
	kinds := map[string]bool{"daemonset": true, "deployment": true, "deploymentconfig": true, "replicaset": true, "replicationcontroller": true, "statefulset": true}
	for _, typ := range []string{TypeContainer, TypeNamespace} {
		for _, r := range run(t, plan, dir, options(typ)) {
			for name, v := range r {
				if optional[name] || textCols[name] || strings.HasPrefix(name, "report_") || strings.HasPrefix(name, "interval_") {
					continue
				}
				f, err := strconv.ParseFloat(v, 64)
				used := strings.HasPrefix(name, "cpu_usage_") || strings.HasPrefix(name, "memory_usage_") || strings.HasPrefix(name, "memory_rss_")
				if (err != nil && (used || v != "")) || f < 0 {
					t.Fatalf("%s = %q", name, v)
				}
			}
			if typ == TypeNamespace {
				continue
			}
			if r["owner_kind"] == "" || r["owner_name"] == "" || r["workload"] == "" || !kinds[r["workload_type"]] {
				t.Fatalf("ROS drops %v", r)
			}
		}
	}
}
