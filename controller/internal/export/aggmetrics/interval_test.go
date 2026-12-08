package aggmetrics

import (
	"testing"
	"time"
)

func TestParseFixedInterval(t *testing.T) {
	step := 15 * time.Second
	d, err := ParseFixedInterval("15m", step)
	if err != nil || d != 15*time.Minute {
		t.Fatalf("15m: %v %v", d, err)
	}
	d, err = ParseFixedInterval("10m", step)
	if err != nil || d != 10*time.Minute {
		t.Fatalf("10m: %v %v", d, err)
	}
	if _, err := ParseFixedInterval("7m", step); err == nil {
		t.Fatal("expected reject 7m")
	}
	if _, err := ParseFixedInterval("1d", step); err == nil {
		t.Fatal("expected reject 1d")
	}
	if NormalizeInterval("none") != "" || NormalizeInterval("None") != "" {
		t.Fatal("none should normalize empty")
	}
	if IsAggregated("") || IsAggregated("none") {
		t.Fatal("raw path")
	}
	if !IsAggregated("5m") {
		t.Fatal("5m aggregated")
	}
}
