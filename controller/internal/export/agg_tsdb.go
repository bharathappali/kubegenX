package export

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/bharathappali/kubegenx/internal/export/aggmetrics"
	"github.com/bharathappali/kubegenx/internal/planner"
	"github.com/bharathappali/kubegenx/internal/samples"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
)

// writeAggBlock writes one slice TSDB block of point-in-time aggregated gauges.
// One sample is emitted per full aggregation window whose start falls in [stepLo, stepHi).
func writeAggBlock(ctx context.Context, plan *planner.Plan, cpuRows []samples.CPURow, memRows []samples.MemRow, gpuRows []samples.GPURow, scratch, exportName, token string, origin, lo, hi time.Time, destRoot string, external map[string]string, wlLo, wlHi, stepLo, stepHi int, emitNS bool, interval time.Duration, nsCPU []samples.CPURow, nsMem []samples.MemRow) (int, int64, error) {
	tmp := filepath.Join(scratch, "tsdb-agg-"+exportName+"-"+token)
	if err := os.RemoveAll(tmp); err != nil {
		return 0, 0, err
	}
	if err := os.MkdirAll(tmp, 0o775); err != nil {
		return 0, 0, err
	}
	defer os.RemoveAll(tmp)
	span := hi.Sub(lo).Milliseconds()
	if span < 1 {
		span = 1
	}
	w, err := tsdb.NewBlockWriter(slog.Default(), tmp, span)
	if err != nil {
		return 0, 0, err
	}
	app := w.Appender(ctx)
	per := int(interval / (time.Duration(plan.StepSeconds) * time.Second))
	if per < 1 {
		w.Close()
		return 0, 0, fmt.Errorf("aggregation interval shorter than step")
	}
	b := &aggBuilder{
		app: app, start: origin.UnixMilli(), stepSec: plan.StepSeconds, plan: plan,
		winLo: lo.UnixMilli(), winHi: hi.UnixMilli(),
		wlLo: wlLo, wlHi: wlHi, stepLo: stepLo, stepHi: stepHi, emitNS: emitNS, per: per,
	}
	if err := b.emit(cpuRows, memRows, gpuRows, nsCPU, nsMem); err != nil {
		w.Close()
		return 0, 0, err
	}
	if b.appended == 0 {
		w.Close()
		return 0, 0, nil
	}
	if err := app.Commit(); err != nil {
		w.Close()
		return 0, 0, err
	}
	id, err := w.Flush(ctx)
	w.Close()
	if err != nil {
		return 0, 0, err
	}
	blockDir := filepath.Join(tmp, id.String())
	ext := map[string]string{}
	for k, v := range external {
		ext[k] = v
	}
	ext[aggmetrics.ExternalLabelsAggregation] = formatAggLabel(interval)
	if err := addThanosMeta(blockDir, plan, exportName, ext); err != nil {
		return 0, 0, err
	}
	dst := filepath.Join(destRoot, id.String())
	if err := copyTree(blockDir, dst); err != nil {
		return 0, 0, err
	}
	dropCache(blockDir)
	dropCache(dst)
	sz, _ := dirSize(dst)
	return 1, sz, nil
}

func formatAggLabel(d time.Duration) string {
	if d%time.Hour == 0 {
		return fmt.Sprintf("%dh", int(d/time.Hour))
	}
	return fmt.Sprintf("%dm", int(d/time.Minute))
}

type aggBuilder struct {
	app      storage.Appender
	start    int64
	stepSec  int
	plan     *planner.Plan
	winLo    int64
	winHi    int64
	wlLo     int
	wlHi     int
	stepLo   int
	stepHi   int
	emitNS   bool
	per      int
	appended int
	err      error
}

func (b *aggBuilder) inShard(workloadID int) bool {
	if b.wlHi <= b.wlLo {
		return true
	}
	return workloadID >= b.wlLo && workloadID < b.wlHi
}

func (b *aggBuilder) accept(ts int64) bool {
	if b.winHi <= b.winLo {
		return true
	}
	return ts >= b.winLo && ts < b.winHi
}

func (b *aggBuilder) emit(cpuRows []samples.CPURow, memRows []samples.MemRow, gpuRows []samples.GPURow, nsCPU []samples.CPURow, nsMem []samples.MemRow) error {
	ns := map[int]planner.Namespace{}
	for _, n := range b.plan.Namespaces {
		ns[n.ID] = n
	}
	wl := map[int]planner.Workload{}
	for _, w := range b.plan.Workloads {
		wl[w.ID] = w
	}
	pod := map[int]planner.Pod{}
	for _, p := range b.plan.Pods {
		pod[p.ID] = p
	}

	cpuIdx := map[[2]uint32]aggmetrics.CPUPoint{}
	for _, r := range cpuRows {
		cpuIdx[[2]uint32{r.CtrID, r.StepIdx}] = aggmetrics.CPUPoint{Life: r.LifeSeq, Usage: r.UsageUs, Throt: r.ThrottledUs}
	}
	wsIdx := map[[2]uint32]float64{}
	rssIdx := map[[2]uint32]float64{}
	for _, r := range memRows {
		wsIdx[[2]uint32{r.CtrID, r.StepIdx}] = float64(r.WsBytes)
		rssIdx[[2]uint32{r.CtrID, r.StepIdx}] = float64(r.RssBytes)
	}
	utilIdx := map[[2]uint32]float64{}
	memCopyIdx := map[[2]uint32]float64{}
	fbIdx := map[[2]uint32]float64{}
	for _, r := range gpuRows {
		utilIdx[[2]uint32{r.GPUEntID, r.StepIdx}] = float64(r.Util)
		memCopyIdx[[2]uint32{r.GPUEntID, r.StepIdx}] = float64(r.MemCopy)
		fbIdx[[2]uint32{r.GPUEntID, r.StepIdx}] = float64(r.FBUsed)
	}

	byPod := map[int][]planner.Container{}
	for _, c := range b.plan.Containers {
		if !b.inShard(c.WorkloadID) {
			continue
		}
		byPod[c.PodID] = append(byPod[c.PodID], c)
	}

	type seriesKey struct {
		ns, kind, workload, container string
	}
	type seriesGroup struct {
		key    seriesKey
		ids    []uint32
		sample planner.Container
		reps   int
		nsID   int
		wlID   int
	}
	groups := map[seriesKey]*seriesGroup{}
	for _, w := range b.plan.Workloads {
		if !b.inShard(w.ID) {
			continue
		}
		nspace := ns[w.NamespaceID]
		var pods []planner.Pod
		for _, p := range b.plan.Pods {
			if p.WorkloadID == w.ID {
				pods = append(pods, p)
			}
		}
		reps := w.Replicas
		if reps < 1 {
			reps = 1
		}
		grouped := map[string][]planner.Container{}
		var names []string
		seen := map[string]bool{}
		for _, p := range pods {
			for _, c := range byPod[p.ID] {
				grouped[c.Name] = append(grouped[c.Name], c)
				if !seen[c.Name] {
					seen[c.Name] = true
					names = append(names, c.Name)
				}
			}
		}
		sort.Strings(names)
		for _, name := range names {
			cs := grouped[name]
			if len(cs) == 0 {
				continue
			}
			k := seriesKey{ns: nspace.Name, kind: w.Kind, workload: w.Name, container: name}
			g := &seriesGroup{key: k, sample: cs[0], reps: reps, nsID: w.NamespaceID, wlID: w.ID}
			for _, c := range cs {
				g.ids = append(g.ids, uint32(c.ID))
			}
			groups[k] = g
		}
	}

	windows := b.windowStarts()
	for _, g := range groups {
		base := map[string]string{
			"namespace": g.key.ns, "container": g.key.container,
			"workload": g.key.workload, "workload_type": kindLower(g.key.kind),
		}
		for _, step0 := range windows {
			ts := b.start + int64(step0)*int64(b.stepSec)*1000
			if !b.accept(ts) {
				continue
			}
			usage := aggmetrics.RateFromMap(g.ids, cpuIdx, step0, b.per, b.stepSec, false)
			throttle := aggmetrics.RateFromMap(g.ids, cpuIdx, step0, b.per, b.stepSec, true)
			mem := aggmetrics.GaugeFromMap(g.ids, wsIdx, step0, b.per)
			rss := aggmetrics.GaugeFromMap(g.ids, rssIdx, step0, b.per)
			b.appendStats(aggmetrics.MetricCPUUsage, base, ts, usage)
			b.appendStats(aggmetrics.MetricCPUThrottle, base, ts, throttle)
			b.appendStats(aggmetrics.MetricMemoryUsage, base, ts, mem)
			b.appendStats(aggmetrics.MetricMemoryRSS, base, ts, rss)
			if g.sample.CPUReqMilli > 0 {
				b.appendStats(aggmetrics.MetricCPURequest, base, ts, aggmetrics.ConstantStats(float64(g.sample.CPUReqMilli)/1000, g.reps))
			}
			if g.sample.CPULimitMilli > 0 {
				b.appendStats(aggmetrics.MetricCPULimit, base, ts, aggmetrics.ConstantStats(float64(g.sample.CPULimitMilli)/1000, g.reps))
			}
			if g.sample.MemReqBytes > 0 {
				b.appendStats(aggmetrics.MetricMemoryRequest, base, ts, aggmetrics.ConstantStats(float64(g.sample.MemReqBytes), g.reps))
			}
			if g.sample.MemLimitBytes > 0 {
				b.appendStats(aggmetrics.MetricMemoryLimit, base, ts, aggmetrics.ConstantStats(float64(g.sample.MemLimitBytes), g.reps))
			}
			if b.err != nil {
				return b.err
			}
		}
	}

	// Accelerators
	gpuByCtr := map[int][]planner.GPUEntity{}
	for _, g := range b.plan.GPUs {
		if !b.inShard(g.WorkloadID) {
			continue
		}
		gpuByCtr[g.ContainerID] = append(gpuByCtr[g.ContainerID], g)
	}
	ctrByID := map[int]planner.Container{}
	for _, c := range b.plan.Containers {
		ctrByID[c.ID] = c
	}
	for cid, gpus := range gpuByCtr {
		c := ctrByID[cid]
		w := wl[c.WorkloadID]
		n := ns[w.NamespaceID]
		p := pod[c.PodID]
		ids := make([]uint32, 0, len(gpus))
		for _, g := range gpus {
			ids = append(ids, uint32(g.ID))
		}
		sample := gpus[0]
		base := map[string]string{
			"UUID": sample.UUID, "device": sample.Device, "modelName": sample.Model, "Hostname": sample.Hostname,
			"exported_namespace": n.Name, "exported_pod": p.Name, "exported_container": c.Name,
			"gpu": strings.TrimPrefix(sample.Device, "nvidia"),
		}
		if sample.MIGProfile != "" {
			base["GPU_I_PROFILE"] = sample.MIGProfile
			base["GPU_I_ID"] = "0"
		}
		for _, step0 := range windows {
			ts := b.start + int64(step0)*int64(b.stepSec)*1000
			if !b.accept(ts) {
				continue
			}
			b.appendStats(aggmetrics.MetricAcceleratorCoreUsage, base, ts, aggmetrics.GPUFromMap(ids, utilIdx, step0, b.per))
			b.appendStats(aggmetrics.MetricAcceleratorMemoryUsage, base, ts, aggmetrics.GPUFromMap(ids, memCopyIdx, step0, b.per))
			b.appendStats(aggmetrics.MetricAcceleratorFrameBufferUsage, base, ts, aggmetrics.GPUFromMap(ids, fbIdx, step0, b.per))
			if b.err != nil {
				return b.err
			}
		}
	}

	if b.emitNS {
		if err := b.emitNamespace(ns, wl, pod, nsCPU, nsMem, windows); err != nil {
			return err
		}
	}
	return b.err
}

func (b *aggBuilder) emitNamespace(ns map[int]planner.Namespace, wl map[int]planner.Workload, pods map[int]planner.Pod, cpuRows []samples.CPURow, memRows []samples.MemRow, windows []int) error {
	cpuIdx := map[[2]uint32]aggmetrics.CPUPoint{}
	for _, r := range cpuRows {
		cpuIdx[[2]uint32{r.CtrID, r.StepIdx}] = aggmetrics.CPUPoint{Life: r.LifeSeq, Usage: r.UsageUs, Throt: r.ThrottledUs}
	}
	wsIdx := map[[2]uint32]float64{}
	rssIdx := map[[2]uint32]float64{}
	for _, r := range memRows {
		wsIdx[[2]uint32{r.CtrID, r.StepIdx}] = float64(r.WsBytes)
		rssIdx[[2]uint32{r.CtrID, r.StepIdx}] = float64(r.RssBytes)
	}

	ctrsByNS := map[int][]uint32{}
	reqCPU := map[int]float64{}
	limCPU := map[int]float64{}
	reqMem := map[int]float64{}
	limMem := map[int]float64{}
	for _, c := range b.plan.Containers {
		w := wl[c.WorkloadID]
		ctrsByNS[w.NamespaceID] = append(ctrsByNS[w.NamespaceID], uint32(c.ID))
		reqCPU[w.NamespaceID] += float64(c.CPUReqMilli) / 1000
		limCPU[w.NamespaceID] += float64(c.CPULimitMilli) / 1000
		reqMem[w.NamespaceID] += float64(c.MemReqBytes)
		limMem[w.NamespaceID] += float64(c.MemLimitBytes)
	}
	podsByNS := map[int]int{}
	for _, p := range pods {
		w := wl[p.WorkloadID]
		podsByNS[w.NamespaceID]++
	}

	for _, n := range b.plan.Namespaces {
		base := map[string]string{"namespace": n.Name}
		ids := ctrsByNS[n.ID]
		for _, step0 := range windows {
			ts := b.start + int64(step0)*int64(b.stepSec)*1000
			if !b.accept(ts) {
				continue
			}
			var usageSteps, throtSteps, wsSteps, rssSteps []float64
			for s := step0; s < step0+b.per; s++ {
				var u, t, ws, rss float64
				for _, id := range ids {
					if v, ok := aggmetrics.StepRate(cpuIdx, id, s, b.stepSec, false); ok {
						u += v
					}
					if v, ok := aggmetrics.StepRate(cpuIdx, id, s, b.stepSec, true); ok {
						t += v
					}
					if v, ok := wsIdx[[2]uint32{id, uint32(s)}]; ok {
						ws += v
					}
					if v, ok := rssIdx[[2]uint32{id, uint32(s)}]; ok {
						rss += v
					}
				}
				usageSteps = append(usageSteps, u)
				throtSteps = append(throtSteps, t)
				wsSteps = append(wsSteps, ws)
				rssSteps = append(rssSteps, rss)
			}
			b.appendStats(aggmetrics.MetricNamespaceCPUUsage, base, ts, aggmetrics.ValuesWindow(usageSteps))
			b.appendStats(aggmetrics.MetricNamespaceCPUThrottle, base, ts, aggmetrics.ValuesWindow(throtSteps))
			b.appendStats(aggmetrics.MetricNamespaceMemoryUsage, base, ts, aggmetrics.ValuesWindow(wsSteps))
			b.appendStats(aggmetrics.MetricNamespaceMemoryRSS, base, ts, aggmetrics.ValuesWindow(rssSteps))
			// Quotas: synthesize hard = sum of container requests/limits in the namespace.
			b.appendStats(aggmetrics.MetricNamespaceCPURequest, base, ts, aggmetrics.ConstantStats(reqCPU[n.ID], 1))
			b.appendStats(aggmetrics.MetricNamespaceCPULimit, base, ts, aggmetrics.ConstantStats(limCPU[n.ID], 1))
			b.appendStats(aggmetrics.MetricNamespaceMemoryRequest, base, ts, aggmetrics.ConstantStats(reqMem[n.ID], 1))
			b.appendStats(aggmetrics.MetricNamespaceMemoryLimit, base, ts, aggmetrics.ConstantStats(limMem[n.ID], 1))
			pc := float64(podsByNS[n.ID])
			b.appendStats(aggmetrics.MetricNamespaceTotalPods, base, ts, aggmetrics.ConstantStats(pc, 1))
			b.appendStats(aggmetrics.MetricNamespaceRunningPods, base, ts, aggmetrics.ConstantStats(pc, 1))
			if b.err != nil {
				return b.err
			}
		}
	}
	return nil
}

func (b *aggBuilder) windowStarts() []int {
	var out []int
	for step0 := 0; step0+b.per <= b.plan.Steps; step0 += b.per {
		if step0 < b.stepLo || step0 >= b.stepHi {
			continue
		}
		out = append(out, step0)
	}
	return out
}

func (b *aggBuilder) appendStats(name string, base map[string]string, ts int64, st aggmetrics.WindowStats) {
	if b.err != nil {
		return
	}
	for _, stat := range aggmetrics.Stats {
		lbl := clone(base)
		lbl[aggmetrics.LabelStat] = stat
		lbls := withName(name, lbl)
		if _, err := b.app.Append(0, lbls, ts, st.ByStat(stat)); err != nil {
			b.err = err
			return
		}
		b.appended++
	}
}
