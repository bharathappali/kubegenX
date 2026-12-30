// Package roscsv writes the ROS-OCP container and namespace CSV reports in the
// format of the Red Hat cost operator (koku-metrics-operator 4.5.1-downstream).
package roscsv

import (
	"strconv"
	"strings"
	"time"
)

const (
	TypeContainer = "container"
	TypeNamespace = "namespace"

	GranularityPod      = "pod"
	GranularityWorkload = "workload"

	// Interval is the operator's ROS query window. The session interval does not change it.
	Interval = 15 * time.Minute
)

const containerHeader = "report_period_start,report_period_end,interval_start,interval_end," +
	"container_name,pod,owner_name,owner_kind,workload,workload_type,namespace,image_name,node,resource_id," +
	"cpu_request_container_avg,cpu_request_container_sum,cpu_limit_container_avg,cpu_limit_container_sum," +
	"cpu_usage_container_avg,cpu_usage_container_min,cpu_usage_container_max,cpu_usage_container_sum," +
	"cpu_throttle_container_avg,cpu_throttle_container_max,cpu_throttle_container_min,cpu_throttle_container_sum," +
	"memory_request_container_avg,memory_request_container_sum,memory_limit_container_avg,memory_limit_container_sum," +
	"memory_usage_container_avg,memory_usage_container_min,memory_usage_container_max,memory_usage_container_sum," +
	"memory_rss_usage_container_avg,memory_rss_usage_container_min,memory_rss_usage_container_max,memory_rss_usage_container_sum," +
	"accelerator_model_name,accelerator_profile_name," +
	"accelerator_core_usage_percentage_min,accelerator_core_usage_percentage_max,accelerator_core_usage_percentage_avg," +
	"accelerator_memory_copy_percentage_min,accelerator_memory_copy_percentage_max,accelerator_memory_copy_percentage_avg," +
	"accelerator_frame_buffer_usage_min,accelerator_frame_buffer_usage_max,accelerator_frame_buffer_usage_avg"

const namespaceHeader = "report_period_start,report_period_end,interval_start,interval_end,namespace," +
	"cpu_request_namespace_sum,cpu_limit_namespace_sum," +
	"cpu_usage_namespace_avg,cpu_usage_namespace_max,cpu_usage_namespace_min," +
	"cpu_throttle_namespace_avg,cpu_throttle_namespace_max,cpu_throttle_namespace_min," +
	"memory_request_namespace_sum,memory_limit_namespace_sum," +
	"memory_usage_namespace_avg,memory_usage_namespace_max,memory_usage_namespace_min," +
	"memory_rss_usage_namespace_avg,memory_rss_usage_namespace_max,memory_rss_usage_namespace_min," +
	"namespace_running_pods_max,namespace_running_pods_avg,namespace_total_pods_max,namespace_total_pods_avg"

// Header is the column list of a report type, in the operator's order.
func Header(typ string) []string {
	if typ == TypeNamespace {
		return strings.Split(namespaceHeader, ",")
	}
	return strings.Split(containerHeader, ",")
}

// Slot is one 15-minute window. Start is the window's first instant.
type Slot struct {
	Start time.Time
}

// Month is the YYYYMM of the report file that holds this window.
func (s Slot) Month() string { return s.Start.UTC().Format("200601") }

// dates are the four leading columns. The operator queries from one second
// past the quarter hour up to the next one, and prints times with String.
func (s Slot) dates() []string {
	t := s.Start.UTC()
	month := time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
	return []string{
		month.String(),
		month.AddDate(0, 1, 0).String(),
		t.Add(time.Second).String(),
		t.Add(Interval).String(),
	}
}

// num is the operator's floatToString.
func num(v float64) string { return strconv.FormatFloat(v, 'f', 6, 64) }

// stat reduces the samples of one metric. With no samples every field is
// empty, which is how the operator writes a metric it did not collect.
type stat struct {
	min, max, sum float64
	n             int
}

func (s *stat) add(v float64) {
	if s.n == 0 || v < s.min {
		s.min = v
	}
	if s.n == 0 || v > s.max {
		s.max = v
	}
	s.sum += v
	s.n++
}

func (s stat) mean() float64 { return s.sum / float64(s.n) }

// spread is a stat over the instances behind one row: avg is the mean of the
// instance means and total is their sum. One instance gives avg == total.
type spread struct {
	means    stat
	min, max float64
}

func (p *spread) add(s stat) {
	if s.n == 0 {
		return
	}
	if p.means.n == 0 || s.min < p.min {
		p.min = s.min
	}
	if p.means.n == 0 || s.max > p.max {
		p.max = s.max
	}
	p.means.add(s.mean())
}

func (p spread) strings() (avg, min, max, sum string) {
	if p.means.n == 0 {
		return "", "", "", ""
	}
	return num(p.means.mean()), num(p.min), num(p.max), num(p.means.sum)
}
