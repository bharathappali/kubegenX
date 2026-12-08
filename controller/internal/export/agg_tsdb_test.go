package export

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bharathappali/kubegenx/internal/export/aggmetrics"
	"github.com/bharathappali/kubegenx/internal/planner"
	"github.com/bharathappali/kubegenx/internal/samples"
)

func TestWriteAggBlockEmitsBlock(t *testing.T) {
	plan := &planner.Plan{
		Dataset: "aggtest", ClusterName: "c", StepSeconds: 15, Steps: 60, ChunkSamples: 60,
		Namespaces: []planner.Namespace{{ID: 0, Name: "ns"}},
		Workloads:  []planner.Workload{{ID: 0, NamespaceID: 0, Kind: "Deployment", Name: "wl", Replicas: 1}},
		Pods:       []planner.Pod{{ID: 0, WorkloadID: 0, Name: "pod-0"}},
		Containers: []planner.Container{{ID: 0, PodID: 0, WorkloadID: 0, Name: "app", CPUReqMilli: 100, MemReqBytes: 1024}},
	}
	var cpu []samples.CPURow
	var mem []samples.MemRow
	for s := uint32(0); s < 60; s++ {
		cpu = append(cpu, samples.CPURow{CtrID: 0, LifeSeq: 0, StepIdx: s, UsageUs: int64(s) * 15_000_000})
		mem = append(mem, samples.MemRow{CtrID: 0, LifeSeq: 0, StepIdx: s, WsBytes: 2048, RssBytes: 1024})
	}
	origin := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	dest := t.TempDir()
	scratch := t.TempDir()
	n, sz, err := writeAggBlock(context.Background(), plan, cpu, mem, nil, scratch, "aggtest", "j0", origin, origin, origin.Add(15*time.Minute), dest, nil, 0, 1, 0, 60, true, 5*time.Minute, cpu, mem)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || sz < 1 {
		t.Fatalf("blocks=%d bytes=%d", n, sz)
	}
	entries, err := filepath.Glob(filepath.Join(dest, "*", "meta.json"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("meta: %v %v", entries, err)
	}
	raw, err := os.ReadFile(entries[0])
	if err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	thanos, _ := meta["thanos"].(map[string]any)
	lbl, _ := thanos["labels"].(map[string]any)
	if lbl[aggmetrics.ExternalLabelsAggregation] != "5m" {
		t.Fatalf("aggregation label: %#v", lbl)
	}
}
