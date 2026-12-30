package app

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bharathappali/kubegenx/internal/store"
)

func TestDeleteParquetBlocksLiveGenericExport(t *testing.T) {
	a, samples := parquetApp(t)
	sid := "gtestdead01"
	if err := a.Store.SaveExport(store.ExportRow{
		Name: sid, Dataset: "e2e", Phase: "Serving", Type: "generic",
		SessionID: sid, CreatedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodDelete, "/api/v1/datasets/e2e/parquet", nil)
	a.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Reason   string   `json:"reason"`
		Sessions []string `json:"sessions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Reason != "KruizeSessionsDependOnParquet" {
		t.Fatalf("reason %q", body.Reason)
	}
	if len(body.Sessions) != 1 || body.Sessions[0] != sid {
		t.Fatalf("sessions %v", body.Sessions)
	}
	if _, err := os.Stat(samples); err != nil {
		t.Fatalf("samples removed: %v", err)
	}
}

func TestDeleteParquetAllowsThanosOnlyAndExpiredGeneric(t *testing.T) {
	a, samples := parquetApp(t)
	if err := a.Store.SaveExport(store.ExportRow{
		Name: "e2e", Dataset: "e2e", Phase: "Serving", Type: "thanos",
		CreatedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.Store.SaveExport(store.ExportRow{
		Name: "gold", Dataset: "e2e", Phase: "Serving", Type: "generic",
		SessionID: "gold", CreatedAt: time.Now().Add(-25 * time.Hour).Unix(),
	}); err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodDelete, "/api/v1/datasets/e2e/parquet", nil)
	a.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(samples); !os.IsNotExist(err) {
		t.Fatalf("samples still present: %v", err)
	}
}

func parquetApp(t *testing.T) (*App, string) {
	t.Helper()
	root := t.TempDir()
	st, err := store.Open(filepath.Join(root, "state"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	samples := filepath.Join(root, "data", "datasets", "e2e", "samples")
	if err := os.MkdirAll(samples, 0o775); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(samples, "chunk.parquet"), []byte("x"), 0o664); err != nil {
		t.Fatal(err)
	}
	return &App{Data: filepath.Join(root, "data"), Store: st}, samples
}
