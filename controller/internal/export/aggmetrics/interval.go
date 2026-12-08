package aggmetrics

import (
	"fmt"
	"strings"
	"time"
)

// FixedIntervals is the Thanos aggregation allowlist shown in the UI.
var FixedIntervals = []string{
	"5m", "10m", "15m", "30m", "1h", "2h", "4h", "6h", "12h",
}

// NormalizeInterval maps UI/API values to a canonical form.
// Empty, "none", and "None" mean raw Thanos (no aggregation).
func NormalizeInterval(s string) string {
	s = strings.TrimSpace(s)
	if s == "" || strings.EqualFold(s, "none") {
		return ""
	}
	return s
}

// ParseFixedInterval accepts only FixedIntervals, and requires the duration to
// be longer than step and an exact multiple of step.
func ParseFixedInterval(s string, step time.Duration) (time.Duration, error) {
	s = NormalizeInterval(s)
	if s == "" {
		return 0, fmt.Errorf("aggregation interval is required")
	}
	ok := false
	for _, v := range FixedIntervals {
		if s == v {
			ok = true
			break
		}
	}
	if !ok {
		return 0, fmt.Errorf("aggregation interval must be one of %s", strings.Join(FixedIntervals, ", "))
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("aggregation interval must be one of %s", strings.Join(FixedIntervals, ", "))
	}
	if step <= 0 {
		return 0, fmt.Errorf("dataset has no data interval")
	}
	if d <= step {
		return 0, fmt.Errorf("aggregation interval must be longer than the data interval")
	}
	if d%step != 0 {
		return 0, fmt.Errorf("aggregation interval must be a multiple of the data interval")
	}
	return d, nil
}

// IsAggregated reports whether interval selects the aggregation TSDB path.
func IsAggregated(s string) bool {
	return NormalizeInterval(s) != ""
}
