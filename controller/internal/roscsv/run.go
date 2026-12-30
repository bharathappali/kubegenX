package roscsv

import (
	"context"
	"fmt"
	"math"
	"sort"

	"github.com/bharathappali/kubegenx/internal/planner"
	"github.com/bharathappali/kubegenx/internal/samples"
)

// usage is one instance, or one namespace, over one window.
type usage struct {
	cpu, throttle, ws, rss stat
}

type accel struct {
	util, copy, fb stat
}

// counter is the last CPU sample seen for a container. It carries across
// batches so the first delta of a chunk has its predecessor.
type counter struct {
	step            int
	usage, throttle int64
	life            uint8
	ok              bool
}

// nsSteps is the per-step sum over a namespace, kept until every container of
// that namespace has been read.
type nsSteps struct {
	usage, throttle, ws, rss []int64
	cpuSeen, memSeen         []bool
}

// tally holds the windows [lo, hi) of one batch.
type tally struct {
	lo, hi int
	usage  []usage // per instance, or per row for a namespace report
	accel  []accel
	open   map[int]*nsSteps
}

func (t *tally) width() int { return t.hi - t.lo }

type idSet struct {
	ctrs, gpus []uint32
}

// Run emits every row in window order, then plan order. It holds one 6-hour
// chunk of windows at a time and reads only that chunk's files. All of a
// batch is computed before its first row is emitted.
func (e *Exporter) Run(ctx context.Context, emit func(Slot, []string) error) error {
	chunk := e.chunk()
	last := make([]counter, len(e.insts))
	sets := map[[2]int]idSet{}
	end := e.first + e.count
	for lo := e.first; lo < end; {
		hi := lo + 1
		for hi < end && hi*e.per/chunk == lo*e.per/chunk {
			hi++
		}
		t := e.newTally(lo, hi)
		if err := e.read(ctx, t, last, sets); err != nil {
			return err
		}
		for k := lo; k < hi; k++ {
			slot := e.slot(k)
			dates := slot.dates()
			for i := range e.rows {
				var rec []string
				if e.typ == TypeNamespace {
					rec = e.namespaceRecord(t, dates, i, k-lo)
				} else {
					rec = e.containerRecord(t, dates, i, k-lo)
				}
				if rec == nil {
					continue
				}
				if err := emit(slot, rec); err != nil {
					return err
				}
			}
		}
		lo = hi
	}
	return nil
}

func (e *Exporter) newTally(lo, hi int) *tally {
	t := &tally{lo: lo, hi: hi, open: map[int]*nsSteps{}}
	n := len(e.insts)
	if e.typ == TypeNamespace {
		n = len(e.rows)
	}
	t.usage = make([]usage, n*(hi-lo))
	nGPU := 0
	for _, in := range e.insts {
		if in.gpu >= 0 {
			nGPU++
		}
	}
	t.accel = make([]accel, nGPU*(hi-lo))
	return t
}

func (e *Exporter) read(ctx context.Context, t *tally, last []counter, sets map[[2]int]idSet) error {
	chunk := e.chunk()
	stepLo, stepHi := t.lo*e.per, t.hi*e.per
	from := stepLo
	if t.lo == e.first && stepLo > 0 {
		from-- // the counter value just before the range
	}
	var items []planner.WorkItem
	for _, it := range e.plan.Items {
		if it.Chunk >= from/chunk && it.Chunk <= (stepHi-1)/chunk {
			items = append(items, it)
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].WlLo != items[j].WlLo {
			return items[i].WlLo < items[j].WlLo
		}
		return items[i].Chunk < items[j].Chunk
	})
	for j, it := range items {
		key := [2]int{it.WlLo, it.WlHi}
		ids, ok := sets[key]
		if !ok {
			ids = e.idsIn(it.WlLo, it.WlHi)
			sets[key] = ids
		}
		if err := e.readItem(ctx, t, it, ids, from, stepLo, stepHi, last); err != nil {
			return err
		}
		next := math.MaxInt
		if j+1 < len(items) {
			next = items[j+1].WlLo
		}
		e.fold(t, next)
	}
	return nil
}

func (e *Exporter) idsIn(wlLo, wlHi int) idSet {
	var s idSet
	for _, in := range e.insts {
		if in.ctr.WorkloadID < wlLo || in.ctr.WorkloadID >= wlHi {
			continue
		}
		s.ctrs = append(s.ctrs, uint32(in.ctr.ID))
		s.gpus = append(s.gpus, in.gpus...)
	}
	return s
}

func (e *Exporter) readItem(ctx context.Context, t *tally, it planner.WorkItem, ids idSet, from, stepLo, stepHi int, last []counter) error {
	perCore := 1e6 * float64(e.plan.StepSeconds)
	path := samples.ItemFile(e.dir, "cpu", it.Chunk, it.Index)
	err := samples.ScanCPU(ctx, path, ids.ctrs, func(r samples.CPURow) error {
		step := int(r.StepIdx)
		if step < from || step >= stepHi {
			return nil
		}
		i := e.byCtr[r.CtrID]
		prev := &last[i]
		if prev.ok && step <= prev.step {
			return fmt.Errorf("%s: container %d is not in step order", path, r.CtrID)
		}
		du, dt := r.UsageUs, r.ThrottledUs
		if prev.ok && prev.step == step-1 && prev.life == r.LifeSeq {
			du -= prev.usage
			dt -= prev.throttle
		}
		*prev = counter{step: step, usage: r.UsageUs, throttle: r.ThrottledUs, life: r.LifeSeq, ok: true}
		if step < stepLo {
			return nil
		}
		du, dt = max(du, 0), max(dt, 0)
		if e.typ == TypeNamespace {
			ns, s := t.steps(e.insts[i].row, e.per), step-stepLo
			ns.usage[s] += du
			ns.throttle[s] += dt
			ns.cpuSeen[s] = true
			return nil
		}
		u := &t.usage[i*t.width()+(step-stepLo)/e.per]
		u.cpu.add(float64(du) / perCore)
		u.throttle.add(float64(dt) / perCore)
		return nil
	})
	if err != nil {
		return err
	}
	if it.Chunk < stepLo/e.chunk() {
		return nil // only the preceding counter was wanted
	}
	path = samples.ItemFile(e.dir, "memory", it.Chunk, it.Index)
	err = samples.ScanMem(ctx, path, ids.ctrs, func(r samples.MemRow) error {
		s := int(r.StepIdx) - stepLo
		if s < 0 || int(r.StepIdx) >= stepHi {
			return nil
		}
		i := e.byCtr[r.CtrID]
		if e.typ == TypeNamespace {
			ns := t.steps(e.insts[i].row, e.per)
			ns.ws[s] += r.WsBytes
			ns.rss[s] += r.RssBytes
			ns.memSeen[s] = true
			return nil
		}
		u := &t.usage[i*t.width()+s/e.per]
		u.ws.add(float64(r.WsBytes))
		u.rss.add(float64(r.RssBytes))
		return nil
	})
	if err != nil {
		return err
	}
	return samples.ScanGPU(ctx, samples.ItemFile(e.dir, "gpu", it.Chunk, it.Index), ids.gpus, func(r samples.GPURow) error {
		s := int(r.StepIdx) - stepLo
		if s < 0 || int(r.StepIdx) >= stepHi {
			return nil
		}
		g := &t.accel[e.byGPU[r.GPUEntID]*t.width()+s/e.per]
		g.util.add(float64(r.Util))
		g.copy.add(float64(r.MemCopy))
		g.fb.add(float64(r.FBUsed) * 1024 * 1024)
		return nil
	})
}

func (e *Exporter) chunk() int {
	if e.plan.ChunkSamples < 1 {
		return max(e.plan.Steps, 1)
	}
	return e.plan.ChunkSamples
}

func (t *tally) steps(row, per int) *nsSteps {
	ns := t.open[row]
	if ns == nil {
		n := t.width() * per
		ns = &nsSteps{
			usage: make([]int64, n), throttle: make([]int64, n), ws: make([]int64, n), rss: make([]int64, n),
			cpuSeen: make([]bool, n), memSeen: make([]bool, n),
		}
		t.open[row] = ns
	}
	return ns
}

// fold reduces the namespaces whose workloads all sit below nextWl.
func (e *Exporter) fold(t *tally, nextWl int) {
	perCore := 1e6 * float64(e.plan.StepSeconds)
	for i, ns := range t.open {
		if e.rows[i].lastWl >= nextWl {
			continue
		}
		for s := range ns.usage {
			u := &t.usage[i*t.width()+s/e.per]
			if ns.cpuSeen[s] {
				u.cpu.add(float64(ns.usage[s]) / perCore)
				u.throttle.add(float64(ns.throttle[s]) / perCore)
			}
			if ns.memSeen[s] {
				u.ws.add(float64(ns.ws[s]))
				u.rss.add(float64(ns.rss[s]))
			}
		}
		delete(t.open, i)
	}
}

// containerRecord is nil when no instance has a sample in the window.
func (e *Exporter) containerRecord(t *tally, dates []string, i, w int) []string {
	r := &e.rows[i]
	var cpu, throttle, ws, rss, util, cp, fb spread
	for j := r.lo; j < r.hi; j++ {
		u := &t.usage[j*t.width()+w]
		cpu.add(u.cpu)
		throttle.add(u.throttle)
		ws.add(u.ws)
		rss.add(u.rss)
		if g := e.insts[j].gpu; g >= 0 {
			a := &t.accel[g*t.width()+w]
			util.add(a.util)
			cp.add(a.copy)
			fb.add(a.fb)
		}
	}
	if cpu.means.n == 0 && ws.means.n == 0 {
		return nil
	}
	rec := make([]string, 0, 49)
	rec = append(rec, dates...)
	rec = append(rec, r.labels...)
	rec = append(rec, r.cpuReq[0], r.cpuReq[1], r.cpuLim[0], r.cpuLim[1])
	avg, lo, hi, sum := cpu.strings()
	rec = append(rec, avg, lo, hi, sum)
	avg, lo, hi, sum = throttle.strings()
	rec = append(rec, avg, hi, lo, sum) // the throttle columns put max before min
	rec = append(rec, r.memReq[0], r.memReq[1], r.memLim[0], r.memLim[1])
	avg, lo, hi, sum = ws.strings()
	rec = append(rec, avg, lo, hi, sum)
	avg, lo, hi, sum = rss.strings()
	rec = append(rec, avg, lo, hi, sum)
	rec = append(rec, r.model, r.profile)
	for _, p := range []spread{util, cp, fb} {
		avg, lo, hi, _ = p.strings()
		rec = append(rec, lo, hi, avg)
	}
	return rec
}

func (e *Exporter) namespaceRecord(t *tally, dates []string, i, w int) []string {
	r := &e.rows[i]
	u := &t.usage[i*t.width()+w]
	if u.cpu.n == 0 && u.ws.n == 0 {
		return nil
	}
	rec := make([]string, 0, 25)
	rec = append(rec, dates...)
	rec = append(rec, r.labels...)
	avgMaxMin := func(s stat) {
		var p spread
		p.add(s)
		avg, lo, hi, _ := p.strings()
		rec = append(rec, avg, hi, lo)
	}
	rec = append(rec, r.cpuReq[0], r.cpuLim[0])
	avgMaxMin(u.cpu)
	avgMaxMin(u.throttle)
	rec = append(rec, r.memReq[0], r.memLim[0])
	avgMaxMin(u.ws)
	avgMaxMin(u.rss)
	return append(rec, r.pods, r.pods, r.pods, r.pods)
}
