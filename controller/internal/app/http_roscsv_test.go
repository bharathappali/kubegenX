package app

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bharathappali/kubegenx/internal/planner"
	"github.com/bharathappali/kubegenx/internal/roscsv"
	"github.com/bharathappali/kubegenx/internal/samples"
	"github.com/bharathappali/kubegenx/internal/sampletest"
	"github.com/bharathappali/kubegenx/internal/spec"
	"github.com/bharathappali/kubegenx/internal/store"
)

type rosServer struct {
	app  *App
	plan *planner.Plan
	url  string
}

// newROSServer serves a generated dataset "e2e" of one day at a 15 s step,
// with sessions "gserving", "gidle" (not serving) and "gyear" (over new year).
func newROSServer(t *testing.T) *rosServer {
	t.Helper()
	root := t.TempDir()
	st, err := store.Open(filepath.Join(root, "state"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	tpl := spec.DefaultTemplate()
	tpl.Time.Duration = "1d"
	plan, err := planner.Build("e2e", tpl, "2026-10-05T00:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	a := &App{Data: filepath.Join(root, "data"), Scratch: filepath.Join(root, "scratch"), Store: st, ConverterImage: "quay.io/x/y:converter-v9"}
	if err := sampletest.WriteDataset(filepath.Join(a.Data, "datasets", "e2e"), plan); err != nil {
		t.Fatal(err)
	}
	for _, row := range []store.ExportRow{
		{Name: "gserving", Phase: "Serving", StartTime: "2026-10-05T00:00:00Z", EndTime: "2026-10-06T00:00:00Z"},
		{Name: "gidle", Phase: "Configured", StartTime: "2026-10-05T00:00:00Z", EndTime: "2026-10-06T00:00:00Z"},
		{Name: "gyear", Phase: "Serving", StartTime: "2026-12-31T12:00:00Z", EndTime: "2027-01-01T12:00:00Z"},
	} {
		row.Dataset, row.Type, row.SessionID, row.Interval, row.CreatedAt = "e2e", "generic", row.Name, "15m", time.Now().Unix()
		if err := st.SaveExport(row); err != nil {
			t.Fatal(err)
		}
	}
	srv := httptest.NewServer(a.Handler())
	t.Cleanup(srv.Close)
	return &rosServer{app: a, plan: plan, url: srv.URL + "/api/v1/datasets/e2e/sessions/"}
}

func (s *rosServer) get(t *testing.T, path string) (*http.Response, []byte) {
	t.Helper()
	res, err := http.Get(s.url + path)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res, body
}

func (s *rosServer) csv(t *testing.T, path string) [][]string {
	t.Helper()
	res, body := s.get(t, path)
	if res.StatusCode != 200 {
		t.Fatalf("%s: %d %s", path, res.StatusCode, body)
	}
	return parseCSV(t, body)
}

func parseCSV(t *testing.T, body []byte) [][]string {
	t.Helper()
	rows, err := csv.NewReader(bytes.NewReader(body)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func attachment(t *testing.T, res *http.Response, contentType, filename string) {
	t.Helper()
	if got := res.Header.Get("Content-Type"); got != contentType {
		t.Errorf("content type %q", got)
	}
	if got := res.Header.Get("Content-Disposition"); got != `attachment; filename="`+filename+`"` {
		t.Errorf("content disposition %q", got)
	}
}

func TestROSCSVEndpoint(t *testing.T) {
	s := newROSServer(t)

	t.Run("container", func(t *testing.T) {
		res, body := s.get(t, "gserving/ros-csv")
		if res.StatusCode != 200 {
			t.Fatalf("%d %s", res.StatusCode, body)
		}
		attachment(t, res, "text/csv; charset=utf-8", "ros-openshift-container-202610.csv")
		if res.ContentLength != -1 {
			t.Error("the response is not streamed")
		}
		if bytes.Contains(body, []byte("\r")) {
			t.Error("CR line endings")
		}
		rows := parseCSV(t, body)
		if strings.Join(rows[0], ",") != strings.Join(roscsv.Header("container"), ",") {
			t.Fatalf("header %v", rows[0])
		}
		if want := 96*len(s.plan.Containers) + 1; len(rows) != want {
			t.Fatalf("%d lines, want %d", len(rows), want)
		}
		if got := strings.Join(rows[1][:4], ","); got != "2026-10-01 00:00:00 +0000 UTC,2026-11-01 00:00:00 +0000 UTC,2026-10-05 00:00:01 +0000 UTC,2026-10-05 00:15:00 +0000 UTC" {
			t.Fatalf("dates %s", got)
		}
		gpu := false
		for _, r := range rows[1:] {
			gpu = gpu || r[38] != ""
		}
		if !gpu {
			t.Error("no row names an accelerator")
		}
	})

	t.Run("namespace", func(t *testing.T) {
		res, body := s.get(t, "gserving/ros-csv?type=namespace")
		attachment(t, res, "text/csv; charset=utf-8", "ros-openshift-namespace-202610.csv")
		if rows := parseCSV(t, body); len(rows) != 96*3+1 || len(rows[1]) != 25 {
			t.Fatalf("%d lines", len(rows))
		}
	})

	t.Run("filters", func(t *testing.T) {
		ns := s.plan.Namespaces
		for query, want := range map[string]int{
			"namespace=" + ns[0].Name:                                            1,
			"namespace=" + ns[0].Name + "," + ns[1].Name:                         2,
			"namespace=" + ns[0].Name + "&namespace=" + ns[2].Name:               2,
			"workload=" + s.plan.Workloads[0].Name + "&end=2026-10-05T01:00:00Z": 1,
		} {
			seen := map[string]bool{}
			for _, r := range s.csv(t, "gserving/ros-csv?"+query)[1:] {
				seen[r[10]] = true
			}
			if len(seen) != want {
				t.Errorf("%s: namespaces %v", query, seen)
			}
		}
		rows := s.csv(t, "gserving/ros-csv?type=namespace&start=2026-10-05T06:00:00Z&end=2026-10-05T06:40:00Z")
		if len(rows) != 2*3+1 || rows[1][2] != "2026-10-05 06:00:01 +0000 UTC" {
			t.Errorf("range gave %d lines, first %v", len(rows), rows[1])
		}
	})

	t.Run("refusals", func(t *testing.T) {
		for path, want := range map[string]int{
			"gnone/ros-csv":                                               404,
			"gnone/ros-csv/files":                                         404,
			"gidle/ros-csv":                                               409,
			"gserving/ros-csv?type=node":                                  400,
			"gserving/ros-csv?type=namespace&workload=x":                  400,
			"gserving/ros-csv?granularity=day":                            400,
			"gserving/ros-csv?package=rar":                                400,
			"gserving/ros-csv?preview=maybe":                              400,
			"gserving/ros-csv?preview=true&limit=0":                       400,
			"gserving/ros-csv?cluster_id=c1":                              400,
			"gserving/ros-csv?start=yesterday":                            400,
			"gserving/ros-csv?start=2026-10-04T23:00:00Z":                 400,
			"gserving/ros-csv?end=2026-10-06T00:15:00Z":                   400,
			"gserving/ros-csv?end=2026-10-05T00:10:00Z":                   400,
			"gserving/ros-csv?namespace=nope":                             404,
			"gserving/ros-csv?workload=nope":                              404,
			"gserving/ros-csv/files?type=namespace&package=targz&limit=x": 400,
		} {
			res, body := s.get(t, path)
			var e map[string]string
			if res.StatusCode != want || json.Unmarshal(body, &e) != nil || e["error"] == "" {
				t.Errorf("%s: %d %s", path, res.StatusCode, body)
			}
		}
	})

	t.Run("preview", func(t *testing.T) {
		for _, typ := range []string{"container", "namespace"} {
			full := s.csv(t, "gserving/ros-csv?type="+typ)
			for limit, want := range map[string]int{"": 50, "&limit=2": 2, "&limit=9999": 200} {
				res, body := s.get(t, "gserving/ros-csv?preview=true&type="+typ+limit)
				var p struct {
					Type      string
					Header    []string
					Rows      [][]string
					TotalRows int
					Truncated bool
					Files     []struct{ Name string }
				}
				if err := json.Unmarshal(body, &p); err != nil || res.StatusCode != 200 {
					t.Fatalf("%d %v %s", res.StatusCode, err, body)
				}
				if p.Type != typ || strings.Join(p.Header, ",") != strings.Join(full[0], ",") || p.TotalRows != len(full)-1 || !p.Truncated || len(p.Files) != 1 {
					t.Errorf("%s%s: %+v", typ, limit, p.Files)
				}
				if len(p.Rows) != want {
					t.Fatalf("%s%s: %d rows", typ, limit, len(p.Rows))
				}
				for i, r := range p.Rows {
					if strings.Join(r, ",") != strings.Join(full[i+1], ",") {
						t.Fatalf("preview row %d differs from the file:\n%v\n%v", i, r, full[i+1])
					}
				}
			}
		}
	})

	t.Run("zip over two months", func(t *testing.T) {
		res, body := s.get(t, "gyear/ros-csv?type=namespace")
		attachment(t, res, "application/zip", "ros-openshift-namespace-202612-202701.zip")
		zr, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
		if err != nil {
			t.Fatal(err)
		}
		if len(zr.File) != 2 || zr.File[0].Name != "ros-openshift-namespace-202612.csv" || zr.File[1].Name != "ros-openshift-namespace-202701.csv" {
			t.Fatalf("entries %v", zr.File)
		}
		for i, f := range zr.File {
			rc, err := f.Open()
			if err != nil {
				t.Fatal(err)
			}
			raw, err := io.ReadAll(rc)
			if err != nil {
				t.Fatal(err)
			}
			rows := parseCSV(t, raw)
			if len(rows) != 48*3+1 || rows[1][0] != []string{"2026-12-01 00:00:00 +0000 UTC", "2027-01-01 00:00:00 +0000 UTC"}[i] {
				t.Errorf("%s: %d lines, %v", f.Name, len(rows), rows[1])
			}
		}
	})

	t.Run("targz", func(t *testing.T) {
		res, body := s.get(t, "gserving/ros-csv?package=targz&cluster_id=c-123")
		if ct := res.Header.Get("Content-Type"); res.StatusCode != 200 || ct != "application/gzip" {
			t.Fatalf("%d %s %s", res.StatusCode, ct, body)
		}
		if cd := res.Header.Get("Content-Disposition"); !regexp.MustCompile(`filename="\d{8}T\d{6}(_\d{1,6})?-cost-mgmt\.tar\.gz"`).MatchString(cd) {
			t.Error(cd)
		}
		names, files := untar(t, body)
		if got := strings.Join(names, ","); got != "ros-openshift-container-202610.0.csv,ros-openshift-namespace-202610.1.csv,manifest.json" {
			t.Fatal(got)
		}
		for name, typ := range map[string]string{names[0]: "container", names[1]: "namespace"} {
			if _, plain := s.get(t, "gserving/ros-csv?type="+typ); !bytes.Equal(plain, files[name]) {
				t.Errorf("%s differs from the plain download", name)
			}
		}
		var m map[string]any
		if err := json.Unmarshal(files["manifest.json"], &m); err != nil {
			t.Fatal(err)
		}
		if m["cluster_id"] != "c-123" || m["version"] != "kubegenx-v9" || m["daily_reports"] != true || m["certified"] != false ||
			m["start"] != "2026-10-05T00:00:00Z" || m["end"] != "2026-10-06T00:00:00Z" || len(m["uuid"].(string)) != 36 {
			t.Errorf("manifest %v", m)
		}
		if len(m["files"].([]any)) != 0 || len(m["resource_optimization_files"].([]any)) != 2 || len(m["cr_status"].(map[string]any)) != 0 {
			t.Errorf("manifest %v", m)
		}
		if _, err := time.Parse(time.RFC3339Nano, m["date"].(string)); err != nil {
			t.Error(err)
		}

		_, body = s.get(t, "gyear/ros-csv?package=targz&type=namespace")
		names, files = untar(t, body)
		if got := strings.Join(names[:4], ","); len(names) != 5 || got != "ros-openshift-container-202612.0.csv,ros-openshift-container-202701.1.csv,ros-openshift-namespace-202612.2.csv,ros-openshift-namespace-202701.3.csv" {
			t.Fatal(names)
		}
		if err := json.Unmarshal(files["manifest.json"], &m); err != nil || m["cluster_id"] != "kgx-e2e" {
			t.Errorf("%v %v", err, m["cluster_id"])
		}
		left, err := os.ReadDir(s.app.Scratch)
		if err != nil || len(left) != 0 {
			t.Errorf("scratch holds %v, %v", left, err)
		}
	})

	t.Run("files", func(t *testing.T) {
		_, body := s.get(t, "gyear/ros-csv/files?type=namespace")
		if want := `{"end":"2027-01-01T12:00:00Z","files":[{"name":"ros-openshift-namespace-202612.csv","rows":144},{"name":"ros-openshift-namespace-202701.csv","rows":144}],"package":"none","start":"2026-12-31T12:00:00Z","type":"namespace","windows":96}`; strings.TrimSpace(string(body)) != want {
			t.Errorf("got %s", body)
		}
	})

	t.Run("matches results", func(t *testing.T) { compareWithResults(t, s) })

	// Last, because they damage the dataset.
	t.Run("a late error breaks the download", func(t *testing.T) {
		if err := os.Remove(samples.ItemFile(filepath.Join(s.app.Data, "datasets", "e2e"), "cpu", 2, 0)); err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{"", "?package=targz"} {
			res, err := http.Get(s.url + "gserving/ros-csv" + q)
			if err != nil {
				t.Fatal(err)
			}
			_, err = io.ReadAll(res.Body)
			res.Body.Close()
			if res.StatusCode != 200 || err == nil {
				t.Errorf("%q: status %d, read error %v", q, res.StatusCode, err)
			}
		}
		if res, body := s.get(t, "gserving/ros-csv?start=2026-10-05T12:00:00Z"); res.StatusCode != 500 {
			t.Errorf("error in the first chunk: %d %s", res.StatusCode, body)
		}
	})
	t.Run("deleted parquet", func(t *testing.T) {
		if err := os.RemoveAll(filepath.Join(s.app.Data, "datasets", "e2e", "samples")); err != nil {
			t.Fatal(err)
		}
		if res, body := s.get(t, "gserving/ros-csv"); res.StatusCode != 409 || !strings.Contains(string(body), "Parquet") {
			t.Errorf("%d %s", res.StatusCode, body)
		}
	})
}

func untar(t *testing.T, body []byte) ([]string, map[string][]byte) {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	var names []string
	files := map[string][]byte{}
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return names, files
		}
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, h.Name)
		files[h.Name] = raw
	}
}

// compareWithResults checks granularity=workload against the JSON /results of
// a 15m session, for every workload and window.
func compareWithResults(t *testing.T, s *rosServer) {
	header := roscsv.Header("container")
	at := map[string]int{}
	for i, n := range header {
		at[n] = i
	}
	rows := map[string][]string{}
	for _, r := range s.csv(t, "gserving/ros-csv?granularity=workload")[1:] {
		rows[r[at["namespace"]]+"/"+r[at["workload"]]+"/"+r[at["container_name"]]+"/"+r[at["interval_end"]]] = r
	}
	compared := 0
	for _, ns := range s.plan.Namespaces {
		for page := 1; page <= 4; page++ {
			_, body := s.get(t, "gserving/results?page="+strconv.Itoa(page)+"&namespace="+url.QueryEscape(ns.Name))
			var got struct {
				Items []struct {
					Namespace, Workload, Container string
					End                            time.Time
					Metrics                        map[string]struct{ Min, Max, Avg, Sum float64 }
				}
			}
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatal(err)
			}
			for _, it := range got.Items {
				key := it.Namespace + "/" + it.Workload + "/" + it.Container + "/" + it.End.UTC().String()
				r, ok := rows[key]
				if !ok {
					t.Fatalf("no CSV row for %s", key)
				}
				for metric, col := range map[string]string{"cpuUsage": "cpu_usage", "cpuThrottle": "cpu_throttle", "memoryUsage": "memory_usage", "memoryRSS": "memory_rss_usage"} {
					m := it.Metrics[metric]
					for stat, want := range map[string]float64{"min": m.Min, "max": m.Max, "avg": m.Avg, "sum": m.Sum} {
						v, err := strconv.ParseFloat(r[at[col+"_container_"+stat]], 64)
						if err != nil || math.Abs(v-want) > 2e-6*math.Max(1, want/1e6) {
							t.Fatalf("%s %s %s: CSV %v, results %v (%v)", key, metric, stat, v, want, err)
						}
					}
				}
				compared++
			}
		}
	}
	if compared != len(rows) || compared == 0 {
		t.Fatalf("compared %d of %d rows", compared, len(rows))
	}
}
