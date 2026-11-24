package metrics

import (
	"fmt"
	"net/http"
	"runtime"
	"sort"
	"strings"
	"sync"
)

// Registry is a thread-safe Prometheus text-format (0.0.4) metric registry using only the Go stdlib.
type Registry struct {
	mu       sync.RWMutex
	helps    map[string]metricMeta
	counters map[string]map[string]float64
	gauges   map[string]map[string]float64
}

type metricMeta struct {
	mType string
	help  string
}

var defaultReg = NewRegistry()

// Default returns the process-wide Prometheus metric registry.
func Default() *Registry {
	return defaultReg
}

// NewRegistry creates an empty metric registry.
func NewRegistry() *Registry {
	return &Registry{
		helps:    make(map[string]metricMeta),
		counters: make(map[string]map[string]float64),
		gauges:   make(map[string]map[string]float64),
	}
}

// IncCounter increments a labeled counter by delta.
func (r *Registry) IncCounter(name, help string, labels map[string]string, delta float64) {
	key := formatLabels(labels)
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.helps[name]; !ok {
		r.helps[name] = metricMeta{mType: "counter", help: help}
	}
	if r.counters[name] == nil {
		r.counters[name] = make(map[string]float64)
	}
	r.counters[name][key] += delta
}

// SetGauge sets a labeled gauge to val.
func (r *Registry) SetGauge(name, help string, labels map[string]string, val float64) {
	key := formatLabels(labels)
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.helps[name]; !ok {
		r.helps[name] = metricMeta{mType: "gauge", help: help}
	}
	if r.gauges[name] == nil {
		r.gauges[name] = make(map[string]float64)
	}
	r.gauges[name][key] = val
}

// ObserveDurationMs records request count and total milliseconds as Prometheus counter pairs.
func (r *Registry) ObserveDurationMs(baseName, help string, labels map[string]string, ms float64) {
	r.IncCounter(baseName+"_count", help+" (count)", labels, 1)
	r.IncCounter(baseName+"_sum", help+" (sum ms)", labels, ms)
}

// ServeHTTP writes all registered metrics and Go runtime stats in Prometheus 0.0.4 text format.
func (r *Registry) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	r.mu.RLock()
	names := make([]string, 0, len(r.helps))
	for k := range r.helps {
		names = append(names, k)
	}
	sort.Strings(names)

	var sb strings.Builder
	sb.WriteString("# HELP go_goroutines Number of active Go goroutines.\n")
	sb.WriteString("# TYPE go_goroutines gauge\n")
	fmt.Fprintf(&sb, "go_goroutines %d\n", runtime.NumGoroutine())
	sb.WriteString("# HELP go_memstats_alloc_bytes Bytes of allocated heap objects.\n")
	sb.WriteString("# TYPE go_memstats_alloc_bytes gauge\n")
	fmt.Fprintf(&sb, "go_memstats_alloc_bytes %d\n", mem.Alloc)

	for _, name := range names {
		meta := r.helps[name]
		if meta.help != "" {
			fmt.Fprintf(&sb, "# HELP %s %s\n", name, meta.help)
		}
		fmt.Fprintf(&sb, "# TYPE %s %s\n", name, meta.mType)

		var series map[string]float64
		if meta.mType == "counter" {
			series = r.counters[name]
		} else {
			series = r.gauges[name]
		}
		lkeys := make([]string, 0, len(series))
		for lk := range series {
			lkeys = append(lkeys, lk)
		}
		sort.Strings(lkeys)
		for _, lk := range lkeys {
			fmt.Fprintf(&sb, "%s%s %g\n", name, lk, series[lk])
		}
	}
	r.mu.RUnlock()

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(sb.String()))
}

func formatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var sb strings.Builder
	sb.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			sb.WriteByte(',')
		}
		esc := strings.ReplaceAll(labels[k], `\`, `\\`)
		esc = strings.ReplaceAll(esc, `"`, `\"`)
		esc = strings.ReplaceAll(esc, "\n", `\n`)
		fmt.Fprintf(&sb, `%s="%s"`, k, esc)
	}
	sb.WriteByte('}')
	return sb.String()
}
