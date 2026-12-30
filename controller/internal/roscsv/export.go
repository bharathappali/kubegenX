package roscsv

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/bharathappali/kubegenx/internal/planner"
)

// Options selects what one report contains.
type Options struct {
	Type        string
	Granularity string
	// Origin is the wall time of step 0, the session start.
	Origin     time.Time
	From, To   time.Time
	Namespaces []string
	Workload   string
}

// Error is a request the exporter refuses, with the HTTP status that fits it.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return e.Message }

func refuse(status int, format string, args ...any) error {
	return &Error{Status: status, Message: fmt.Sprintf(format, args...)}
}

// Exporter computes one report from a dataset's plan and Parquet files.
type Exporter struct {
	plan   *planner.Plan
	dir    string
	typ    string
	origin time.Time
	per    int // steps in one window
	first  int // index of the first window
	count  int // number of windows
	rows   []row
	insts  []instance
	byCtr  map[uint32]int
	byGPU  map[uint32]int
}

// row is one output line per window: a container instance, a workload's
// container name, or a namespace. Its instances are insts[lo:hi].
type row struct {
	ctrs   []planner.Container
	lo, hi int
	// lastWl is the highest workload id behind the row.
	lastWl int
	labels []string
	// fixed holds request and limit columns, constant over time.
	cpuReq, cpuLim, memReq, memLim [2]string
	model, profile                 string
	pods                           string
}

type instance struct {
	ctr  planner.Container
	row  int
	gpus []uint32
	// gpu indexes the accelerator tallies, -1 without a GPU.
	gpu int
}

// New resolves the windows and rows. It does not read samples.
func New(plan *planner.Plan, dataDir string, o Options) (*Exporter, error) {
	if o.Type == "" {
		o.Type = TypeContainer
	}
	if o.Type != TypeContainer && o.Type != TypeNamespace {
		return nil, refuse(http.StatusBadRequest, "type must be container or namespace")
	}
	if o.Granularity == "" {
		o.Granularity = GranularityPod
	}
	if o.Granularity != GranularityPod && o.Granularity != GranularityWorkload {
		return nil, refuse(http.StatusBadRequest, "granularity must be pod or workload")
	}
	if o.Type == TypeNamespace && o.Workload != "" {
		return nil, refuse(http.StatusBadRequest, "workload applies to type=container only")
	}
	step := time.Duration(plan.StepSeconds) * time.Second
	if step <= 0 || Interval%step != 0 {
		return nil, refuse(http.StatusBadRequest, "dataset step must divide 15m")
	}
	e := &Exporter{
		plan: plan, dir: dataDir, typ: o.Type, origin: o.Origin.UTC(), per: int(Interval / step),
	}
	// Only windows that are whole in both the range and the generated data.
	if d := o.From.Sub(e.origin); d > 0 {
		e.first = int((d + Interval - 1) / Interval)
	}
	last := plan.Steps / e.per
	if n := int(o.To.Sub(e.origin) / Interval); n < last {
		last = n
	}
	e.count = last - e.first
	if e.count < 1 {
		return nil, refuse(http.StatusBadRequest, "the range holds no complete 15-minute window")
	}
	rows, err := buildRows(plan, o)
	if err != nil {
		return nil, err
	}
	e.bind(rows)
	return e, nil
}

func (e *Exporter) bind(rows []row) {
	gpus := map[int][]uint32{}
	if e.typ == TypeContainer {
		for _, g := range e.plan.GPUs {
			gpus[g.ContainerID] = append(gpus[g.ContainerID], uint32(g.ID))
		}
	}
	e.rows, e.insts = rows, nil
	e.byCtr, e.byGPU = map[uint32]int{}, map[uint32]int{}
	nGPU := 0
	for i := range e.rows {
		r := &e.rows[i]
		r.lo = len(e.insts)
		for _, c := range r.ctrs {
			in := instance{ctr: c, row: i, gpus: gpus[c.ID], gpu: -1}
			if len(in.gpus) > 0 {
				in.gpu = nGPU
				nGPU++
				for _, id := range in.gpus {
					e.byGPU[id] = in.gpu
				}
			}
			e.byCtr[uint32(c.ID)] = len(e.insts)
			e.insts = append(e.insts, in)
			if c.WorkloadID > r.lastWl {
				r.lastWl = c.WorkloadID
			}
		}
		r.hi = len(e.insts)
	}
}

// Type is TypeContainer or TypeNamespace.
func (e *Exporter) Type() string { return e.typ }

// Head narrows the report to what its first n rows need.
func (e *Exporter) Head(n int) *Exporter {
	h := *e
	if len(e.rows) == 0 || n < 1 {
		return &h
	}
	if w := (n + len(e.rows) - 1) / len(e.rows); w < h.count {
		h.count = w
	}
	if n < len(e.rows) {
		h.bind(append([]row(nil), e.rows[:n]...))
	}
	return &h
}

func (e *Exporter) slot(k int) Slot {
	return Slot{Start: e.origin.Add(time.Duration(k) * Interval)}
}

// Window is the wall time the report covers, and how many windows that is.
func (e *Exporter) Window() (start, end time.Time, windows int) {
	return e.slot(e.first).Start, e.slot(e.first + e.count).Start, e.count
}

// TotalRows is rows per window times windows. A row with no samples in a
// window is left out of the report, so this is an upper bound.
func (e *Exporter) TotalRows() int { return len(e.rows) * e.count }

// File is one monthly report.
type File struct {
	Name  string `json:"name"`
	Month string `json:"-"`
	Rows  int    `json:"rows"`
}

// Files lists the monthly reports in order.
func (e *Exporter) Files() []File {
	var out []File
	for k := e.first; k < e.first+e.count; k++ {
		m := e.slot(k).Month()
		if len(out) == 0 || out[len(out)-1].Month != m {
			out = append(out, File{Name: FileName(e.typ, m), Month: m})
		}
		out[len(out)-1].Rows += len(e.rows)
	}
	return out
}

func buildRows(plan *planner.Plan, o Options) ([]row, error) {
	keep := map[int]bool{}
	names := map[int]string{}
	known := map[string]bool{}
	for _, n := range plan.Namespaces {
		names[n.ID] = n.Name
		known[n.Name] = true
		keep[n.ID] = len(o.Namespaces) == 0
	}
	for _, want := range o.Namespaces {
		if !known[want] {
			return nil, refuse(http.StatusNotFound, "namespace %s not found", want)
		}
		for id, name := range names {
			if name == want {
				keep[id] = true
			}
		}
	}
	wls := map[int]planner.Workload{}
	found := false
	for _, w := range plan.Workloads {
		if !keep[w.NamespaceID] || (o.Workload != "" && w.Name != o.Workload) {
			continue
		}
		wls[w.ID] = w
		found = true
	}
	if o.Workload != "" && !found {
		return nil, refuse(http.StatusNotFound, "workload %s not found", o.Workload)
	}
	if o.Type == TypeNamespace {
		return namespaceRows(plan, keep, wls), nil
	}
	return containerRows(plan, names, wls, o.Granularity), nil
}

func containerRows(plan *planner.Plan, nsNames map[int]string, wls map[int]planner.Workload, granularity string) []row {
	pods := map[int]planner.Pod{}
	for _, p := range plan.Pods {
		pods[p.ID] = p
	}
	gpus := map[int]planner.GPUEntity{}
	for _, g := range plan.GPUs {
		if _, ok := gpus[g.ContainerID]; !ok {
			gpus[g.ContainerID] = g
		}
	}
	type key struct {
		wl   int
		name string
	}
	at := map[key]int{}
	var rows []row
	for _, c := range plan.Containers {
		w, ok := wls[c.WorkloadID]
		if !ok {
			continue
		}
		pod := pods[c.PodID]
		if granularity == GranularityWorkload {
			k := key{w.ID, c.Name}
			if i, ok := at[k]; ok {
				rows[i].ctrs = append(rows[i].ctrs, c)
				continue
			}
			at[k] = len(rows)
			pod = planner.Pod{}
		}
		ownerKind, ownerName := owner(w)
		r := row{ctrs: []planner.Container{c}, labels: []string{
			c.Name, pod.Name, ownerName, ownerKind, w.Name, strings.ToLower(w.Kind),
			nsNames[w.NamespaceID], c.Image, pod.Node, "", // no provider id in the plan
		}}
		if g, ok := gpus[c.ID]; ok {
			r.model, r.profile = g.Model, g.MIGProfile
		}
		rows = append(rows, r)
	}
	for i := range rows {
		r := &rows[i]
		r.cpuReq = avgSum(r.ctrs, func(c planner.Container) float64 { return float64(c.CPUReqMilli) / 1000 })
		r.cpuLim = avgSum(r.ctrs, func(c planner.Container) float64 { return float64(c.CPULimitMilli) / 1000 })
		r.memReq = avgSum(r.ctrs, func(c planner.Container) float64 { return float64(c.MemReqBytes) })
		r.memLim = avgSum(r.ctrs, func(c planner.Container) float64 { return float64(c.MemLimitBytes) })
	}
	return rows
}

// owner is the direct owner of a workload's pods.
func owner(w planner.Workload) (kind, name string) {
	if w.Kind == "Deployment" {
		return "ReplicaSet", w.Name + "-" + w.RSHash
	}
	return w.Kind, w.Name
}

// avgSum formats a request or limit. Zero means it is not set.
func avgSum(ctrs []planner.Container, of func(planner.Container) float64) [2]string {
	var s stat
	for _, c := range ctrs {
		if v := of(c); v > 0 {
			s.add(v)
		}
	}
	if s.n == 0 {
		return [2]string{}
	}
	return [2]string{num(s.mean()), num(s.sum)}
}

// namespaceRows has a row for each namespace that runs containers. The plan
// has no ResourceQuota, so the quota columns are the sum of the containers'
// requests and limits, as in the aggregated Thanos export.
func namespaceRows(plan *planner.Plan, keep map[int]bool, wls map[int]planner.Workload) []row {
	ctrs := map[int][]planner.Container{}
	for _, c := range plan.Containers {
		if w, ok := wls[c.WorkloadID]; ok {
			ctrs[w.NamespaceID] = append(ctrs[w.NamespaceID], c)
		}
	}
	pods := map[int]int{}
	for _, p := range plan.Pods {
		if w, ok := wls[p.WorkloadID]; ok {
			pods[w.NamespaceID]++
		}
	}
	var rows []row
	for _, n := range plan.Namespaces {
		if !keep[n.ID] || len(ctrs[n.ID]) == 0 {
			continue
		}
		var cpuReq, cpuLim, memReq, memLim int64
		for _, c := range ctrs[n.ID] {
			cpuReq += int64(c.CPUReqMilli)
			cpuLim += int64(c.CPULimitMilli)
			memReq += c.MemReqBytes
			memLim += c.MemLimitBytes
		}
		rows = append(rows, row{
			ctrs: ctrs[n.ID], labels: []string{n.Name}, pods: num(float64(pods[n.ID])),
			cpuReq: [2]string{num(float64(cpuReq) / 1000)},
			cpuLim: [2]string{num(float64(cpuLim) / 1000)},
			memReq: [2]string{num(float64(memReq))},
			memLim: [2]string{num(float64(memLim))},
		})
	}
	return rows
}
