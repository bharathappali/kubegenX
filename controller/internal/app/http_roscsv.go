package app

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/bharathappali/kubegenx/internal/roscsv"
	"github.com/google/uuid"
)

const (
	rosPreviewRows    = 50
	rosPreviewRowsMax = 200
)

var errPreviewFull = errors.New("preview is full")

// rosRequest is a validated ros-csv call.
type rosRequest struct {
	report *roscsv.Exporter
	// namespaces is set for package=targz, which always carries both types.
	namespaces *roscsv.Exporter
	typ        string
	targz      bool
	preview    bool
	limit      int
	clusterID  string
}

// rosReport checks the session, the samples and the query. It writes the
// error response itself.
func (a *App) rosReport(w http.ResponseWriter, r *http.Request) (*rosRequest, bool) {
	id, ok := a.servingSession(w, r)
	if !ok {
		return nil, false
	}
	row, err := a.Store.GetExport(id)
	if err != nil {
		writeErr(w, 404, "session not found")
		return nil, false
	}
	plan, err := loadPlan(a.Data, row.Dataset)
	if err != nil {
		writeErr(w, 404, err.Error())
		return nil, false
	}
	dir := filepath.Join(a.Data, "datasets", row.Dataset)
	gone, err := a.Store.ParquetDeleted(row.Dataset)
	if err != nil {
		writeErr(w, 500, err.Error())
		return nil, false
	}
	if _, err := os.Stat(filepath.Join(dir, "samples")); gone || os.IsNotExist(err) {
		writeErr(w, 409, "the dataset's Parquet samples were deleted, so there is nothing to export")
		return nil, false
	}
	origin, err := time.Parse(time.RFC3339, row.StartTime)
	if err != nil {
		writeErr(w, 500, err.Error())
		return nil, false
	}
	end, err := time.Parse(time.RFC3339, row.EndTime)
	if err != nil {
		writeErr(w, 500, err.Error())
		return nil, false
	}

	q := r.URL.Query()
	from, to := origin, end
	for _, edge := range []struct {
		name string
		at   *time.Time
	}{{"start", &from}, {"end", &to}} {
		s := q.Get(edge.name)
		if s == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			writeErr(w, 400, edge.name+" must be RFC3339")
			return nil, false
		}
		*edge.at = t
	}
	if from.Before(origin) || to.After(end) {
		writeErr(w, 400, "start and end must sit inside the session window")
		return nil, false
	}

	req := &rosRequest{typ: q.Get("type"), limit: rosPreviewRows, clusterID: q.Get("cluster_id")}
	if req.typ == "" {
		req.typ = roscsv.TypeContainer
	}
	switch q.Get("package") {
	case "", "none":
	case "targz":
		req.targz = true
	default:
		writeErr(w, 400, "package must be none or targz")
		return nil, false
	}
	if req.clusterID != "" && !req.targz {
		writeErr(w, 400, "cluster_id applies to package=targz only")
		return nil, false
	}
	if req.clusterID == "" {
		req.clusterID = plan.ClusterName
	}
	if s := q.Get("preview"); s != "" {
		if req.preview, err = strconv.ParseBool(s); err != nil {
			writeErr(w, 400, "preview must be true or false")
			return nil, false
		}
	}
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			writeErr(w, 400, "limit must be a positive number")
			return nil, false
		}
		req.limit = min(n, rosPreviewRowsMax)
	}

	opts := roscsv.Options{
		Type: req.typ, Granularity: q.Get("granularity"), Origin: origin, From: from, To: to,
		Workload: q.Get("workload"),
	}
	for _, v := range q["namespace"] {
		for _, n := range strings.Split(v, ",") {
			if n = strings.TrimSpace(n); n != "" {
				opts.Namespaces = append(opts.Namespaces, n)
			}
		}
	}
	if req.report, err = roscsv.New(plan, dir, opts); err != nil {
		writeROSErr(w, err)
		return nil, false
	}
	if req.targz {
		opts.Type, opts.Workload = roscsv.TypeNamespace, ""
		ns, err := roscsv.New(plan, dir, opts)
		if err != nil {
			writeROSErr(w, err)
			return nil, false
		}
		req.namespaces = ns
		if req.typ == roscsv.TypeNamespace {
			opts.Type = roscsv.TypeContainer
			ctrs, err := roscsv.New(plan, dir, opts)
			if err != nil {
				writeROSErr(w, err)
				return nil, false
			}
			req.report = ctrs
		}
	}
	return req, true
}

func writeROSErr(w http.ResponseWriter, err error) {
	var refused *roscsv.Error
	if errors.As(err, &refused) {
		writeErr(w, refused.Status, refused.Message)
		return
	}
	writeErr(w, 500, err.Error())
}

// files names what the call produces, with the upload names for an archive.
func (q *rosRequest) files() []roscsv.File {
	files := q.report.Files()
	if !q.targz {
		return files
	}
	files = append(files, q.namespaces.Files()...)
	for i := range files {
		files[i].Name = roscsv.UploadName(files[i].Name, i)
	}
	return files
}

func (a *App) sessionROSFiles(w http.ResponseWriter, r *http.Request) {
	req, ok := a.rosReport(w, r)
	if !ok {
		return
	}
	start, end, windows := req.report.Window()
	pkg := "none"
	if req.targz {
		pkg = "targz"
	}
	writeJSON(w, 200, map[string]any{
		"type": req.typ, "package": pkg, "files": req.files(),
		"start": start.Format(time.RFC3339), "end": end.Format(time.RFC3339), "windows": windows,
	})
}

func (a *App) sessionROSCSV(w http.ResponseWriter, r *http.Request) {
	req, ok := a.rosReport(w, r)
	if !ok {
		return
	}
	if req.preview {
		a.rosPreview(w, r, req)
		return
	}
	// started turns true once the status line is out. An error before that
	// is a normal JSON error. After it, only a broken connection can tell
	// the client that the file is incomplete.
	started := false
	begin := func(contentType, filename string) {
		started = true
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", filename))
		w.WriteHeader(200)
	}
	var err error
	switch files := req.report.Files(); {
	case req.targz:
		err = a.rosArchive(w, r, req, begin)
	case len(files) == 1:
		err = streamROSCSV(w, r, req.report, func() { begin("text/csv; charset=utf-8", files[0].Name) })
	default:
		name := fmt.Sprintf("ros-openshift-%s-%s-%s.zip", req.typ, files[0].Month, files[len(files)-1].Month)
		err = streamROSZip(w, r, req.report, func() { begin("application/zip", name) })
	}
	if err == nil {
		return
	}
	if r.Context().Err() == nil {
		slogErr("ros csv "+r.PathValue("id"), err)
	}
	if !started {
		writeErr(w, 500, err.Error())
		return
	}
	panic(http.ErrAbortHandler)
}

// eachWindow runs the report and calls next when a new window starts.
func eachWindow(ctx context.Context, e *roscsv.Exporter, next func(roscsv.Slot) error, emit func([]string) error) error {
	var at time.Time
	return e.Run(ctx, func(s roscsv.Slot, rec []string) error {
		if !s.Start.Equal(at) {
			at = s.Start
			if err := next(s); err != nil {
				return err
			}
		}
		return emit(rec)
	})
}

// streamROSCSV sends one CSV, flushed at every window. begin runs when the
// first chunk has been computed.
func streamROSCSV(w http.ResponseWriter, r *http.Request, e *roscsv.Exporter, begin func()) error {
	out := csv.NewWriter(w)
	open := false
	start := func() error {
		if open {
			return nil
		}
		open = true
		begin()
		return out.Write(roscsv.Header(e.Type()))
	}
	err := eachWindow(r.Context(), e, func(roscsv.Slot) error {
		if err := start(); err != nil {
			return err
		}
		return flushCSV(w, out)
	}, out.Write)
	if err != nil {
		return err
	}
	if err := start(); err != nil {
		return err
	}
	out.Flush()
	return out.Error()
}

func flushCSV(w http.ResponseWriter, out *csv.Writer) error {
	out.Flush()
	if err := out.Error(); err != nil {
		return err
	}
	return http.NewResponseController(w).Flush()
}

// streamROSZip sends one CSV per month.
func streamROSZip(w http.ResponseWriter, r *http.Request, e *roscsv.Exporter, begin func()) error {
	var zw *zip.Writer
	var out *csv.Writer
	month := ""
	open := func(m string) error {
		if zw == nil {
			begin()
			zw = zip.NewWriter(w)
		}
		if out != nil {
			out.Flush()
			if err := out.Error(); err != nil {
				return err
			}
		}
		f, err := zw.CreateHeader(&zip.FileHeader{Name: roscsv.FileName(e.Type(), m), Method: zip.Deflate, Modified: time.Now().UTC()})
		if err != nil {
			return err
		}
		month, out = m, csv.NewWriter(f)
		return out.Write(roscsv.Header(e.Type()))
	}
	err := eachWindow(r.Context(), e, func(s roscsv.Slot) error {
		if s.Month() != month {
			if err := open(s.Month()); err != nil {
				return err
			}
		}
		out.Flush()
		if err := out.Error(); err != nil {
			return err
		}
		if err := zw.Flush(); err != nil {
			return err
		}
		return http.NewResponseController(w).Flush()
	}, func(rec []string) error { return out.Write(rec) })
	if err != nil {
		return err
	}
	if zw == nil {
		if err := open(e.Files()[0].Month); err != nil {
			return err
		}
	}
	out.Flush()
	if err := out.Error(); err != nil {
		return err
	}
	return zw.Close()
}

// rosArchive sends the operator's upload: the container and namespace CSVs
// of every month, then manifest.json. A tar entry needs its size first, so
// each CSV is written to scratch before it is copied into the archive.
func (a *App) rosArchive(w http.ResponseWriter, r *http.Request, req *rosRequest, begin func(contentType, filename string)) error {
	if a.Scratch != "" {
		if err := os.MkdirAll(a.Scratch, 0o775); err != nil {
			return err
		}
	}
	dir, err := os.MkdirTemp(a.Scratch, "ros-csv-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	now := time.Now().UTC()
	gz := gzip.NewWriter(w)
	open := false
	// tick sends an empty gzip block at every window, so the route does not
	// time out while a CSV is still being written to scratch.
	tick := func() error {
		if !open {
			open = true
			begin("application/gzip", roscsv.ArchiveName(now))
		}
		if err := gz.Flush(); err != nil {
			return err
		}
		return http.NewResponseController(w).Flush()
	}
	tw := tar.NewWriter(gz)
	names := []string{}
	for _, e := range []*roscsv.Exporter{req.report, req.namespaces} {
		paths, err := writeROSFiles(r.Context(), e, dir, tick)
		if err != nil {
			return err
		}
		if err := tick(); err != nil {
			return err
		}
		for _, path := range paths {
			name := roscsv.UploadName(filepath.Base(path), len(names))
			if err := addTarFile(tw, name, path); err != nil {
				return err
			}
			if err := os.Remove(path); err != nil {
				return err
			}
			names = append(names, name)
		}
	}
	start, end, _ := req.report.Window()
	raw, err := json.Marshal(roscsv.Manifest{
		UUID: uuid.NewString(), ClusterID: req.clusterID, Version: a.rosVersion(), Date: now,
		Files: []string{}, ROSFiles: names, Start: start, End: end, DailyReports: true,
	})
	if err != nil {
		return err
	}
	if err := tw.WriteHeader(&tar.Header{Name: "manifest.json", Size: int64(len(raw)), Mode: 0o644, ModTime: now}); err != nil {
		return err
	}
	if _, err := tw.Write(raw); err != nil {
		return err
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return gz.Close()
}

// writeROSFiles writes every month of a report under dir and returns the paths.
func writeROSFiles(ctx context.Context, e *roscsv.Exporter, dir string, tick func() error) ([]string, error) {
	files := map[string]*os.File{}
	defer func() {
		for _, f := range files {
			f.Close()
		}
	}()
	outs := map[string]*csv.Writer{}
	var paths []string
	for _, f := range e.Files() {
		path := filepath.Join(dir, f.Name)
		file, err := os.Create(path)
		if err != nil {
			return nil, err
		}
		files[f.Month], outs[f.Month] = file, csv.NewWriter(file)
		if err := outs[f.Month].Write(roscsv.Header(e.Type())); err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}
	var out *csv.Writer
	err := eachWindow(ctx, e, func(s roscsv.Slot) error {
		out = outs[s.Month()]
		return tick()
	}, func(rec []string) error { return out.Write(rec) })
	if err != nil {
		return nil, err
	}
	for _, o := range outs {
		o.Flush()
		if err := o.Error(); err != nil {
			return nil, err
		}
	}
	return paths, nil
}

func addTarFile(tw *tar.Writer, name, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if err := tw.WriteHeader(&tar.Header{Name: name, Size: st.Size(), Mode: 0o644, ModTime: st.ModTime()}); err != nil {
		return err
	}
	_, err = io.Copy(tw, f)
	return err
}

// rosVersion is kubegenx-<image tag>, read from the converter image, which is
// released with the controller.
func (a *App) rosVersion() string {
	if _, tag, ok := strings.Cut(filepath.Base(a.ConverterImage), ":"); ok && tag != "" {
		return "kubegenx-" + strings.TrimPrefix(tag, "converter-")
	}
	return "kubegenx-dev"
}

func (a *App) rosPreview(w http.ResponseWriter, r *http.Request, req *rosRequest) {
	e := req.report
	if req.targz && req.typ == roscsv.TypeNamespace {
		e = req.namespaces
	}
	rows := [][]string{}
	err := e.Head(req.limit).Run(r.Context(), func(_ roscsv.Slot, rec []string) error {
		if len(rows) == req.limit {
			return errPreviewFull
		}
		rows = append(rows, rec)
		return nil
	})
	if err != nil && !errors.Is(err, errPreviewFull) {
		slogErr("ros csv preview "+r.PathValue("id"), err)
		writeErr(w, 500, err.Error())
		return
	}
	total := e.TotalRows()
	writeJSON(w, 200, map[string]any{
		"type": e.Type(), "header": roscsv.Header(e.Type()), "rows": rows,
		"totalRows": total, "truncated": total > len(rows), "files": req.files(),
	})
}
