// Package sampletest writes small Parquet datasets for tests, in the worker's
// file layout. No production code imports it.
package sampletest

import (
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/bharathappali/kubegenx/internal/generate"
	"github.com/bharathappali/kubegenx/internal/planner"
	"github.com/bharathappali/kubegenx/internal/samples"
	"github.com/parquet-go/parquet-go"
)

// parquet-go reads uint8 fields but cannot write them, so the files are
// written through these int32 columns.
type cpuDisk struct {
	CtrID       uint32 `parquet:"ctr_id"`
	LifeSeq     int32  `parquet:"life_seq"`
	StepIdx     uint32 `parquet:"step_idx"`
	UsageUs     int64  `parquet:"usage_us"`
	ThrottledUs int64  `parquet:"throttled_us"`
}

type memDisk struct {
	CtrID    uint32 `parquet:"ctr_id"`
	LifeSeq  int32  `parquet:"life_seq"`
	StepIdx  uint32 `parquet:"step_idx"`
	WsBytes  int64  `parquet:"ws_bytes"`
	RssBytes int64  `parquet:"rss_bytes"`
}

type gpuDisk struct {
	GPUEntID uint32 `parquet:"gpu_ent_id"`
	StepIdx  uint32 `parquet:"step_idx"`
	Util     int32  `parquet:"util"`
	MemCopy  int32  `parquet:"memcopy"`
	FBUsed   uint32 `parquet:"fb_used_mib"`
}

// WriteItem writes the files of one work item. The gpu file is written only
// when there are gpu rows, as the worker does.
func WriteItem(dir string, chunk, index int, cpu []samples.CPURow, mem []samples.MemRow, gpu []samples.GPURow) error {
	err := write(samples.ItemFile(dir, "cpu", chunk, index), cpu, func(r samples.CPURow) cpuDisk {
		return cpuDisk{r.CtrID, int32(r.LifeSeq), r.StepIdx, r.UsageUs, r.ThrottledUs}
	})
	if err != nil {
		return err
	}
	err = write(samples.ItemFile(dir, "memory", chunk, index), mem, func(r samples.MemRow) memDisk {
		return memDisk{r.CtrID, int32(r.LifeSeq), r.StepIdx, r.WsBytes, r.RssBytes}
	})
	if err != nil || len(gpu) == 0 {
		return err
	}
	return write(samples.ItemFile(dir, "gpu", chunk, index), gpu, func(r samples.GPURow) gpuDisk {
		return gpuDisk{r.GPUEntID, r.StepIdx, int32(r.Util), int32(r.MemCopy), r.FBUsed}
	})
}

func write[T, D any](path string, rows []T, disk func(T) D) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o775); err != nil {
		return err
	}
	out := make([]D, len(rows))
	for i, r := range rows {
		out[i] = disk(r)
	}
	return parquet.WriteFile(path, out)
}

// WriteDataset writes the plan and every sample the worker would generate
// for it under dir, a datasets/<name> directory.
func WriteDataset(dir string, plan *planner.Plan) error {
	raw, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(dir, "plan"), 0o775); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "plan", "generation.json"), raw, 0o664); err != nil {
		return err
	}
	type total struct{ usage, throttled int64 }
	totals := map[int]*total{}
	cs := plan.ChunkSamples
	for _, it := range plan.Items { // chunks ascend, so the counters run on
		var cpu []samples.CPURow
		var mem []samples.MemRow
		var gpu []samples.GPURow
		for _, c := range plan.Containers {
			if c.WorkloadID < it.WlLo || c.WorkloadID >= it.WlHi {
				continue
			}
			sum := totals[c.ID]
			if sum == nil {
				sum = &total{}
				totals[c.ID] = sum
			}
			for i := 0; i < cs; i++ {
				step := it.Chunk*cs + i
				life := uint8(0)
				if c.RestartAt >= 0 && step >= c.RestartAt {
					life = 1
				}
				if step == c.RestartAt {
					*sum = total{usage: generate.RestartStartupUs}
				} else {
					du, dt := generate.CPUInc(plan.Seed, uint32(c.ID), uint32(it.Chunk), uint32(i), c.CPUMeanMilli, c.CPULimitMilli)
					sum.usage += du
					sum.throttled += dt
				}
				ws, rss := generate.MemAt(plan.Seed, uint32(c.ID), uint32(it.Chunk), uint32(i), c.MemMeanBytes, c.MemLimitBytes)
				cpu = append(cpu, samples.CPURow{CtrID: uint32(c.ID), LifeSeq: life, StepIdx: uint32(step), UsageUs: sum.usage, ThrottledUs: sum.throttled})
				mem = append(mem, samples.MemRow{CtrID: uint32(c.ID), LifeSeq: life, StepIdx: uint32(step), WsBytes: ws, RssBytes: rss})
			}
		}
		for _, g := range plan.GPUs {
			if g.WorkloadID < it.WlLo || g.WorkloadID >= it.WlHi {
				continue
			}
			for i := 0; i < cs; i++ {
				util, copied, fb := generate.GPUAt(plan.Seed, uint32(g.ID), uint32(it.Chunk), uint32(i), g.UtilLo, g.UtilHi, g.FBTotalMiB)
				gpu = append(gpu, samples.GPURow{GPUEntID: uint32(g.ID), StepIdx: uint32(it.Chunk*cs + i), Util: util, MemCopy: copied, FBUsed: fb})
			}
		}
		if err := WriteItem(dir, it.Chunk, it.Index, cpu, mem, gpu); err != nil {
			return err
		}
	}
	return nil
}
