package main

import (
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"time"
)

// Result stores summary metrics for a benchmark run.
type Result struct {
	Name       string
	TotalOps   int64
	Duration   time.Duration
	OpsPerSec  float64
	AvgLatency time.Duration
	P50Latency time.Duration
	P90Latency time.Duration
	P99Latency time.Duration
	MaxLatency time.Duration
}

// LatencyCollector records request durations with reservoir sampling for memory efficiency.
type LatencyCollector struct {
	mu       sync.Mutex
	samples  []time.Duration
	totalOps int64
	maxCap   int
}

func NewCollector(capacity int) *LatencyCollector {
	if capacity <= 0 {
		capacity = 50000
	}
	if capacity > 100000 {
		capacity = 100000
	}
	return &LatencyCollector{
		samples: make([]time.Duration, 0, capacity),
		maxCap:  capacity,
	}
}

func (c *LatencyCollector) Record(d time.Duration) {
	c.mu.Lock()
	c.totalOps++
	if len(c.samples) < c.maxCap {
		c.samples = append(c.samples, d)
	} else if c.totalOps%10 == 0 && len(c.samples) > 0 {
		// Reservoir replacement
		c.samples[int(c.totalOps)%len(c.samples)] = d
	}
	c.mu.Unlock()
}

func (c *LatencyCollector) Summarize(name string, totalDuration time.Duration) Result {
	c.mu.Lock()
	defer c.mu.Unlock()

	res := Result{
		Name:     name,
		TotalOps: c.totalOps,
		Duration: totalDuration,
	}

	if totalDuration > 0 {
		res.OpsPerSec = float64(c.totalOps) / totalDuration.Seconds()
	}

	if len(c.samples) == 0 {
		return res
	}

	sort.Slice(c.samples, func(i, j int) bool {
		return c.samples[i] < c.samples[j]
	})

	var sum time.Duration
	for _, s := range c.samples {
		sum += s
	}
	res.AvgLatency = sum / time.Duration(len(c.samples))
	res.P50Latency = c.samples[len(c.samples)*50/100]
	res.P90Latency = c.samples[len(c.samples)*90/100]
	res.P99Latency = c.samples[len(c.samples)*99/100]
	res.MaxLatency = c.samples[len(c.samples)-1]

	return res
}

func logMessage(out io.Writer, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	fmt.Print(msg)
	if out != nil {
		_, _ = out.Write([]byte(msg))
	}
}

func printHeader(out io.Writer) {
	logMessage(out, "\n%-32s | %10s | %14s | %10s | %10s | %10s\n",
		"BENCHMARK TEST", "OPS", "THROUGHPUT", "AVG LAT", "P90 LAT", "P99 LAT")
	logMessage(out, "--------------------------------------------------------------------------------------------------\n")
}

func printResult(out io.Writer, r Result) {
	logMessage(out, "%-32s | %10d | %11.0f ops/s | %10s | %10s | %10s\n",
		r.Name, r.TotalOps, r.OpsPerSec,
		formatDuration(r.AvgLatency),
		formatDuration(r.P90Latency),
		formatDuration(r.P99Latency))
}

func formatDuration(d time.Duration) string {
	if d < time.Microsecond {
		return fmt.Sprintf("%dns", d.Nanoseconds())
	}
	if d < time.Millisecond {
		return fmt.Sprintf("%.2fµs", float64(d.Nanoseconds())/1000.0)
	}
	return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000.0)
}

func createOutputFile(filename string) (*os.File, error) {
	return os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
}
