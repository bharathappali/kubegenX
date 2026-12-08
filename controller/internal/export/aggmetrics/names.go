// Package aggmetrics holds names and intervals for the Thanos aggregation TSDB
// path. Raw Thanos (counters / recording rules) and the Aggregation API do not
// import these constants.
package aggmetrics

// Stat label values for every aggregated gauge series.
const (
	LabelStat = "stat"
	StatAvg   = "avg"
	StatMin   = "min"
	StatMax   = "max"
	StatSum   = "sum"
)

// Stats is the fixed set emitted for each metric.
var Stats = []string{StatAvg, StatMin, StatMax, StatSum}

// Container-scoped gauges.
const (
	MetricCPUUsage      = "cpu_usage"
	MetricCPUThrottle   = "cpu_throttle"
	MetricMemoryUsage   = "memory_usage"
	MetricMemoryRSS     = "memory_rss"
	MetricCPURequest    = "cpu_request"
	MetricCPULimit      = "cpu_limit"
	MetricMemoryRequest = "memory_request"
	MetricMemoryLimit   = "memory_limit"
)

// Namespace-scoped gauges.
const (
	MetricNamespaceCPURequest    = "namespace_cpu_request"
	MetricNamespaceCPULimit      = "namespace_cpu_limit"
	MetricNamespaceMemoryRequest = "namespace_memory_request"
	MetricNamespaceMemoryLimit   = "namespace_memory_limit"
	MetricNamespaceCPUUsage      = "namespace_cpu_usage"
	MetricNamespaceCPUThrottle   = "namespace_cpu_throttle"
	MetricNamespaceMemoryUsage   = "namespace_memory_usage"
	MetricNamespaceMemoryRSS     = "namespace_memory_rss"
	MetricNamespaceTotalPods     = "namespace_total_pods"
	MetricNamespaceRunningPods   = "namespace_running_pods"
)

// Accelerator gauges (already point-in-time in source data).
const (
	MetricAcceleratorCoreUsage        = "accelerator_core_usage"
	MetricAcceleratorMemoryUsage      = "accelerator_memory_usage"
	MetricAcceleratorFrameBufferUsage = "accelerator_frame_buffer_usage"
)

// ExternalLabelsAggregation is the optional Thanos external label key.
const ExternalLabelsAggregation = "aggregation"
