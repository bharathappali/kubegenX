package export

import (
	"context"
	"fmt"
	"time"

	"github.com/bharathappali/kubegenx/internal/export/aggmetrics"
	"github.com/bharathappali/kubegenx/internal/planner"
	"github.com/bharathappali/kubegenx/internal/samples"
)

// BlockJob is one independently writable 2h block: a single parquet item
// over one 2h slice. Workers claim these and write them in parallel.
type BlockJob struct {
	ID     string
	Chunk  int
	Index  int
	WlLo   int
	WlHi   int
	StepLo int
	StepHi int
	EmitNS bool
}

// BlockJobs lists every 2h block in the plan. A 6h item becomes three jobs.
func BlockJobs(plan *planner.Plan) []BlockJob {
	if plan == nil {
		return nil
	}
	var out []BlockJob
	for _, it := range plan.Items {
		for _, sl := range itemSlices(plan, it) {
			out = append(out, BlockJob{
				ID:     fmt.Sprintf("c%04d-i%06d-s%d", it.Chunk, it.Index, sl.lo),
				Chunk:  it.Chunk,
				Index:  it.Index,
				WlLo:   it.WlLo,
				WlHi:   it.WlHi,
				StepLo: sl.lo,
				StepHi: sl.hi,
				EmitNS: sl.emitNS,
			})
		}
	}
	return out
}

// ConvertBlock reads one item's parquet and writes its 2h block onto destRoot.
// When interval is non-zero (Thanos aggregation path), it writes aggregated
// gauges instead of raw counters. intervalRaw is the UI/API string (e.g. "15m").
func ConvertBlock(ctx context.Context, plan *planner.Plan, datasetDir, scratch, exportName, destRoot string, origin time.Time, external map[string]string, job BlockJob, intervalRaw string) (int64, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	cpu, err := samples.ReadCPUFile(samples.ItemFile(datasetDir, "cpu", job.Chunk, job.Index))
	if err != nil {
		return 0, err
	}
	mem, err := samples.ReadMemFile(samples.ItemFile(datasetDir, "memory", job.Chunk, job.Index))
	if err != nil {
		return 0, err
	}
	gpu, err := samples.ReadGPUFile(samples.ItemFile(datasetDir, "gpu", job.Chunk, job.Index))
	if err != nil {
		return 0, err
	}
	dropCache(samples.ItemFile(datasetDir, "cpu", job.Chunk, job.Index))
	dropCache(samples.ItemFile(datasetDir, "memory", job.Chunk, job.Index))
	dropCache(samples.ItemFile(datasetDir, "gpu", job.Chunk, job.Index))
	sec := time.Duration(plan.StepSeconds) * time.Second
	lo := origin.Add(time.Duration(job.StepLo) * sec)
	hi := origin.Add(time.Duration(job.StepHi) * sec)

	intervalRaw = aggmetrics.NormalizeInterval(intervalRaw)
	if intervalRaw == "" {
		_, sz, err := writeBlock(ctx, plan, cpu, mem, gpu, scratch, exportName, job.ID, origin, lo, hi, destRoot, external, job.WlLo, job.WlHi, job.StepLo, job.StepHi, job.EmitNS)
		return sz, err
	}
	interval, err := aggmetrics.ParseFixedInterval(intervalRaw, sec)
	if err != nil {
		return 0, err
	}
	// Windows may extend past this chunk; pull the next chunk's same item index when needed.
	cpu = appendChunkStepsCPU(cpu, plan, datasetDir, job, interval)
	mem = appendChunkStepsMem(mem, plan, datasetDir, job, interval)
	gpu = appendChunkStepsGPU(gpu, plan, datasetDir, job, interval)

	var nsCPU []samples.CPURow
	var nsMem []samples.MemRow
	if job.EmitNS {
		nsCPU, nsMem, err = loadChunkAllItems(plan, datasetDir, job.Chunk, interval)
		if err != nil {
			return 0, err
		}
	}
	_, sz, err := writeAggBlock(ctx, plan, cpu, mem, gpu, scratch, exportName, job.ID, origin, lo, hi, destRoot, external, job.WlLo, job.WlHi, job.StepLo, job.StepHi, job.EmitNS, interval, nsCPU, nsMem)
	return sz, err
}

func appendChunkStepsCPU(cpu []samples.CPURow, plan *planner.Plan, datasetDir string, job BlockJob, interval time.Duration) []samples.CPURow {
	per := int(interval / (time.Duration(plan.StepSeconds) * time.Second))
	chunkSamples := plan.ChunkSamples
	if chunkSamples < 1 {
		chunkSamples = 1440
	}
	need := job.StepHi + per
	chunkEnd := (job.Chunk + 1) * chunkSamples
	if need <= chunkEnd || job.Chunk+1 >= plan.Chunks {
		return cpu
	}
	extra, err := samples.ReadCPUFile(samples.ItemFile(datasetDir, "cpu", job.Chunk+1, job.Index))
	if err != nil {
		return cpu
	}
	dropCache(samples.ItemFile(datasetDir, "cpu", job.Chunk+1, job.Index))
	return append(cpu, extra...)
}

func appendChunkStepsMem(mem []samples.MemRow, plan *planner.Plan, datasetDir string, job BlockJob, interval time.Duration) []samples.MemRow {
	per := int(interval / (time.Duration(plan.StepSeconds) * time.Second))
	chunkSamples := plan.ChunkSamples
	if chunkSamples < 1 {
		chunkSamples = 1440
	}
	need := job.StepHi + per
	chunkEnd := (job.Chunk + 1) * chunkSamples
	if need <= chunkEnd || job.Chunk+1 >= plan.Chunks {
		return mem
	}
	extra, err := samples.ReadMemFile(samples.ItemFile(datasetDir, "memory", job.Chunk+1, job.Index))
	if err != nil {
		return mem
	}
	dropCache(samples.ItemFile(datasetDir, "memory", job.Chunk+1, job.Index))
	return append(mem, extra...)
}

func appendChunkStepsGPU(gpu []samples.GPURow, plan *planner.Plan, datasetDir string, job BlockJob, interval time.Duration) []samples.GPURow {
	per := int(interval / (time.Duration(plan.StepSeconds) * time.Second))
	chunkSamples := plan.ChunkSamples
	if chunkSamples < 1 {
		chunkSamples = 1440
	}
	need := job.StepHi + per
	chunkEnd := (job.Chunk + 1) * chunkSamples
	if need <= chunkEnd || job.Chunk+1 >= plan.Chunks {
		return gpu
	}
	extra, err := samples.ReadGPUFile(samples.ItemFile(datasetDir, "gpu", job.Chunk+1, job.Index))
	if err != nil {
		return gpu
	}
	dropCache(samples.ItemFile(datasetDir, "gpu", job.Chunk+1, job.Index))
	return append(gpu, extra...)
}

func loadChunkAllItems(plan *planner.Plan, datasetDir string, chunk int, interval time.Duration) ([]samples.CPURow, []samples.MemRow, error) {
	per := int(interval / (time.Duration(plan.StepSeconds) * time.Second))
	chunkSamples := plan.ChunkSamples
	if chunkSamples < 1 {
		chunkSamples = 1440
	}
	chunks := []int{chunk}
	if per > 0 && chunk+1 < plan.Chunks {
		chunks = append(chunks, chunk+1)
	}
	var cpu []samples.CPURow
	var mem []samples.MemRow
	for _, ch := range chunks {
		for _, it := range plan.Items {
			if it.Chunk != ch {
				continue
			}
			c, err := samples.ReadCPUFile(samples.ItemFile(datasetDir, "cpu", it.Chunk, it.Index))
			if err != nil {
				return nil, nil, err
			}
			m, err := samples.ReadMemFile(samples.ItemFile(datasetDir, "memory", it.Chunk, it.Index))
			if err != nil {
				return nil, nil, err
			}
			cpu = append(cpu, c...)
			mem = append(mem, m...)
			dropCache(samples.ItemFile(datasetDir, "cpu", it.Chunk, it.Index))
			dropCache(samples.ItemFile(datasetDir, "memory", it.Chunk, it.Index))
		}
	}
	return cpu, mem, nil
}
