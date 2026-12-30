package roscsv

import (
	"strconv"
	"strings"
	"time"
)

// FileName is the operator's name for a monthly report on disk.
func FileName(typ, month string) string {
	return "ros-openshift-" + typ + "-" + month + ".csv"
}

// UploadName is the name a report gets inside the archive. The operator
// numbers all files of one archive with a single running index.
func UploadName(name string, idx int) string {
	return strings.TrimSuffix(name, ".csv") + "." + strconv.Itoa(idx) + ".csv"
}

// ArchiveName is the operator's name for an upload created at now.
func ArchiveName(now time.Time) string {
	stamp := strings.Replace(now.UTC().Format("20060102T150405.999999"), ".", "_", 1)
	return stamp + "-cost-mgmt.tar.gz"
}

// Manifest is the operator's manifest.json.
type Manifest struct {
	UUID         string    `json:"uuid"`
	ClusterID    string    `json:"cluster_id"`
	Version      string    `json:"version"`
	Date         time.Time `json:"date"`
	Files        []string  `json:"files"`
	ROSFiles     []string  `json:"resource_optimization_files"`
	Start        time.Time `json:"start"`
	End          time.Time `json:"end"`
	CRStatus     struct{}  `json:"cr_status"`
	Certified    bool      `json:"certified"`
	DailyReports bool      `json:"daily_reports"`
}
