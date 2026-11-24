package campanile

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// CronMatches evaluates whether time t matches a standard 5-field (or 6/7-field Quartz-style) cron expression.
// Fields (5-field): minute hour day-of-month month day-of-week.
// If 6+ fields are provided (Quartz format: sec min hour dom month dow [year]), field 0 (seconds) is ignored.
func CronMatches(expr string, t time.Time) (bool, error) {
	fields := strings.Fields(strings.TrimSpace(expr))
	if len(fields) == 6 || len(fields) == 7 {
		fields = fields[1:6]
	}
	if len(fields) != 5 {
		return false, fmt.Errorf("invalid cron expression %q: expected 5 fields", expr)
	}

	checks := []struct {
		spec string
		val  int
		min  int
		max  int
	}{
		{fields[0], t.Minute(), 0, 59},
		{fields[1], t.Hour(), 0, 23},
		{fields[2], t.Day(), 1, 31},
		{fields[3], int(t.Month()), 1, 12},
		{fields[4], int(t.Weekday()), 0, 6},
	}

	for _, c := range checks {
		ok, err := matchField(c.spec, c.val, c.min, c.max)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func matchField(spec string, val, minV, maxV int) (bool, error) {
	if spec == "*" || spec == "?" {
		return true, nil
	}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		step := 1
		if idx := strings.Index(part, "/"); idx != -1 {
			st, err := strconv.Atoi(part[idx+1:])
			if err != nil || st <= 0 {
				return false, fmt.Errorf("invalid step in cron field %q", spec)
			}
			step = st
			part = part[:idx]
		}

		lo, hi := minV, maxV
		if part == "*" || part == "?" {
			// full range
		} else if dash := strings.Index(part, "-"); dash != -1 {
			a, err1 := strconv.Atoi(part[:dash])
			b, err2 := strconv.Atoi(part[dash+1:])
			if err1 != nil || err2 != nil {
				return false, fmt.Errorf("invalid range in cron field %q", spec)
			}
			lo, hi = a, b
		} else {
			n, err := strconv.Atoi(part)
			if err != nil {
				return false, fmt.Errorf("invalid number in cron field %q", spec)
			}
			if step == 1 {
				if val == n || (maxV == 6 && n == 7 && val == 0) {
					return true, nil
				}
				continue
			}
			lo = n
		}

		if val >= lo && val <= hi && (val-lo)%step == 0 {
			return true, nil
		}
	}
	return false, nil
}
