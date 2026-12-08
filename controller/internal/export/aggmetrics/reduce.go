package aggmetrics

import "math"

// WindowStats is min/max/avg/sum over one aggregation window.
type WindowStats struct {
	Min, Max, Avg, Sum float64
}

// ByStat returns the value for a Stat* constant.
func (s WindowStats) ByStat(stat string) float64 {
	switch stat {
	case StatMin:
		return s.Min
	case StatMax:
		return s.Max
	case StatSum:
		return s.Sum
	default:
		return s.Avg
	}
}

// CPUPoint is one step of cumulative CPU counters for a container.
type CPUPoint struct {
	Life  uint8
	Usage int64
	Throt int64
}

// RateFromMap reduces using a sparse (ctr,step) → CPUPoint index.
// Mirrors Aggregation API aggRate: per-replica mean over the window, then
// min/max across steps, avg/sum across replica means.
func RateFromMap(ctrIDs []uint32, idx map[[2]uint32]CPUPoint, step0, n, stepSec int, throttle bool) WindowStats {
	if stepSec < 1 {
		stepSec = 1
	}
	min := math.MaxFloat64
	var max float64
	var means []float64
	for _, id := range ctrIDs {
		var vals []float64
		for s := step0; s < step0+n; s++ {
			cur, ok := idx[[2]uint32{id, uint32(s)}]
			if !ok {
				continue
			}
			var delta int64
			if prev, ok := idx[[2]uint32{id, uint32(s - 1)}]; ok && prev.Life == cur.Life {
				if throttle {
					delta = cur.Throt - prev.Throt
				} else {
					delta = cur.Usage - prev.Usage
				}
			} else if throttle {
				delta = cur.Throt
			} else {
				delta = cur.Usage
			}
			if delta < 0 {
				delta = 0
			}
			v := float64(delta) / 1e6 / float64(stepSec)
			vals = append(vals, v)
			if v < min {
				min = v
			}
			if v > max {
				max = v
			}
		}
		if len(vals) > 0 {
			means = append(means, mean(vals))
		}
	}
	return finish(min, max, means)
}

// GaugeFromMap reduces sparse gauge samples across replicas.
func GaugeFromMap(ctrIDs []uint32, idx map[[2]uint32]float64, step0, n int) WindowStats {
	min := math.MaxFloat64
	var max float64
	var means []float64
	for _, id := range ctrIDs {
		var vals []float64
		for s := step0; s < step0+n; s++ {
			v, ok := idx[[2]uint32{id, uint32(s)}]
			if !ok {
				continue
			}
			vals = append(vals, v)
			if v < min {
				min = v
			}
			if v > max {
				max = v
			}
		}
		if len(vals) > 0 {
			means = append(means, mean(vals))
		}
	}
	return finish(min, max, means)
}

// ValuesWindow reduces a single series of per-step values (e.g. namespace totals).
func ValuesWindow(vals []float64) WindowStats {
	if len(vals) == 0 {
		return WindowStats{}
	}
	min := math.MaxFloat64
	var max, sum float64
	for _, v := range vals {
		sum += v
		if v < min {
			min = v
		}
		if v > max {
			max = v
		}
	}
	return WindowStats{Min: round6(min), Max: round6(max), Avg: round6(sum / float64(len(vals))), Sum: round6(sum)}
}

// ConstantStats is request/limit style: min=max=avg=per, sum=per*replicas.
func ConstantStats(per float64, replicas int) WindowStats {
	if replicas < 1 {
		replicas = 1
	}
	return WindowStats{Min: per, Max: per, Avg: per, Sum: per * float64(replicas)}
}

// GPUFromMap reduces GPU entity gauges over a window.
func GPUFromMap(ids []uint32, idx map[[2]uint32]float64, step0, n int) WindowStats {
	min := math.MaxFloat64
	var max float64
	var vals []float64
	for _, id := range ids {
		for s := step0; s < step0+n; s++ {
			v, ok := idx[[2]uint32{id, uint32(s)}]
			if !ok {
				continue
			}
			vals = append(vals, v)
			if v < min {
				min = v
			}
			if v > max {
				max = v
			}
		}
	}
	if len(vals) == 0 {
		return WindowStats{}
	}
	sum := 0.0
	for _, v := range vals {
		sum += v
	}
	return WindowStats{Min: round6(min), Max: round6(max), Avg: round6(sum / float64(len(vals))), Sum: round6(sum)}
}

// StepRate returns cores/sec at step s for one container, or false if missing.
func StepRate(idx map[[2]uint32]CPUPoint, id uint32, s, stepSec int, throttle bool) (float64, bool) {
	if stepSec < 1 {
		stepSec = 1
	}
	cur, ok := idx[[2]uint32{id, uint32(s)}]
	if !ok {
		return 0, false
	}
	var delta int64
	if prev, ok := idx[[2]uint32{id, uint32(s - 1)}]; ok && prev.Life == cur.Life {
		if throttle {
			delta = cur.Throt - prev.Throt
		} else {
			delta = cur.Usage - prev.Usage
		}
	} else if throttle {
		delta = cur.Throt
	} else {
		delta = cur.Usage
	}
	if delta < 0 {
		delta = 0
	}
	return float64(delta) / 1e6 / float64(stepSec), true
}

func finish(min, max float64, means []float64) WindowStats {
	if min == math.MaxFloat64 {
		min = 0
	}
	var sum float64
	for _, m := range means {
		sum += m
	}
	avg := 0.0
	if len(means) > 0 {
		avg = sum / float64(len(means))
	}
	return WindowStats{Min: round6(min), Max: round6(max), Avg: round6(avg), Sum: round6(sum)}
}

func mean(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	var s float64
	for _, x := range v {
		s += x
	}
	return s / float64(len(v))
}

func round6(v float64) float64 {
	return math.Round(v*1e6) / 1e6
}
