package aggmetrics

import "testing"

func TestRateFromMap(t *testing.T) {
	idx := map[[2]uint32]CPUPoint{
		{1, 0}: {Life: 0, Usage: 0},
		{1, 1}: {Life: 0, Usage: 15_000_000}, // 1 core over 15s
		{1, 2}: {Life: 0, Usage: 30_000_000},
		{1, 3}: {Life: 0, Usage: 45_000_000},
	}
	st := RateFromMap([]uint32{1}, idx, 1, 3, 15, false)
	if st.Avg < 0.9 || st.Avg > 1.1 {
		t.Fatalf("avg=%v want ~1", st.Avg)
	}
	if st.Min != st.Max || st.Min != 1 {
		t.Fatalf("min/max=%v/%v", st.Min, st.Max)
	}
}

func TestConstantStats(t *testing.T) {
	st := ConstantStats(0.5, 3)
	if st.Avg != 0.5 || st.Sum != 1.5 {
		t.Fatalf("%+v", st)
	}
}
