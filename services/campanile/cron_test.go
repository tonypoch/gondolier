package campanile

import (
	"testing"
	"time"
)

func TestCronMatches(t *testing.T) {
	ts := time.Date(2026, 11, 24, 15, 30, 0, 0, time.UTC) // Tuesday (weekday=2)

	cases := []struct {
		expr string
		want bool
	}{
		{"30 15 * * *", true},
		{"*/15 15 * * 2", true},
		{"0 15 * * *", false},
		{"0 30 15 * * 2", true}, // Quartz 6-field
		{"10,20,30 10-18 * 11 1-5", true},
		{"10,20 10-18 * 11 1-5", false},
	}

	for _, tc := range cases {
		got, err := CronMatches(tc.expr, ts)
		if err != nil {
			t.Fatalf("CronMatches(%q) unexpected error: %v", tc.expr, err)
		}
		if got != tc.want {
			t.Errorf("CronMatches(%q) = %v, want %v", tc.expr, got, tc.want)
		}
	}
}
