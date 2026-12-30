package samples

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"

	"github.com/parquet-go/parquet-go"
)

// ReadCPUMatching decodes the row groups whose ctr_id range overlaps ids.
// ReadCPUFile still reads every row; Thanos conversion uses that path.
func ReadCPUMatching(path string, ids []uint32) ([]CPURow, error) {
	return readMatching(path, ids, cpuID)
}

// ReadMemMatching decodes the row groups whose ctr_id range overlaps ids.
func ReadMemMatching(path string, ids []uint32) ([]MemRow, error) {
	return readMatching(path, ids, memID)
}

// ScanCPU calls fn for every row of the wanted containers, in file order,
// without keeping the rows. A missing file is an error here.
func ScanCPU(ctx context.Context, path string, ids []uint32, fn func(CPURow) error) error {
	return scanMatching(ctx, path, "ctr_id", ids, cpuID, fn)
}

// ScanMem is ScanCPU for the memory feature.
func ScanMem(ctx context.Context, path string, ids []uint32, fn func(MemRow) error) error {
	return scanMatching(ctx, path, "ctr_id", ids, memID, fn)
}

// ScanGPU is ScanCPU for the gpu feature. ids are GPU entity ids.
func ScanGPU(ctx context.Context, path string, ids []uint32, fn func(GPURow) error) error {
	return scanMatching(ctx, path, "gpu_ent_id", ids, gpuID, fn)
}

func cpuID(r CPURow) uint32 { return r.CtrID }
func memID(r MemRow) uint32 { return r.CtrID }
func gpuID(r GPURow) uint32 { return r.GPUEntID }

func readMatching[T any](path string, ids []uint32, idOf func(T) uint32) ([]T, error) {
	var out []T
	err := scanMatching(context.Background(), path, "ctr_id", ids, idOf, func(r T) error {
		out = append(out, r)
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

func scanMatching[T any](ctx context.Context, path, column string, ids []uint32, idOf func(T) uint32, fn func(T) error) error {
	if len(ids) == 0 {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		return err
	}
	lo, hi := ids[0], ids[0]
	want := make(map[uint32]bool, len(ids))
	for _, id := range ids {
		want[id] = true
		if id < lo {
			lo = id
		}
		if id > hi {
			hi = id
		}
	}
	buf := make([]T, 4096)
	for _, rg := range pf.RowGroups() {
		if !rowGroupInRange(rg, column, lo, hi) {
			continue
		}
		if err := scanRowGroup(ctx, rg, buf, want, idOf, fn); err != nil {
			return err
		}
	}
	return nil
}

func scanRowGroup[T any](ctx context.Context, rg parquet.RowGroup, buf []T, want map[uint32]bool, idOf func(T) uint32, fn func(T) error) error {
	reader := parquet.NewGenericRowGroupReader[T](rg)
	defer reader.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := reader.Read(buf)
		for i := 0; i < n; i++ {
			if !want[idOf(buf[i])] {
				continue
			}
			if err := fn(buf[i]); err != nil {
				return err
			}
		}
		if err == io.EOF || (err == nil && n == 0) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func rowGroupHasIDs(rg parquet.RowGroup, lo, hi uint32) bool {
	return rowGroupInRange(rg, "ctr_id", lo, hi)
}

func rowGroupInRange(rg parquet.RowGroup, column string, lo, hi uint32) bool {
	cols := rg.Schema().Columns()
	idx := -1
	for i, path := range cols {
		if len(path) > 0 && path[len(path)-1] == column {
			idx = i
			break
		}
	}
	chunks := rg.ColumnChunks()
	if idx < 0 || idx >= len(chunks) {
		return true
	}
	bounded, ok := chunks[idx].(*parquet.FileColumnChunk)
	if !ok {
		return true
	}
	min, max, ok := bounded.Bounds()
	if !ok {
		return true
	}
	return max.Uint32() >= lo && min.Uint32() <= hi
}
