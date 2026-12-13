package telemetry

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"runtime/metrics"
	"strconv"
	"sync/atomic"
	"time"

	"gosql/internal/catalog"
)

type memSnapshot struct {
	allocBytes uint64
	sysBytes   uint64
	numGC      uint64
}

func readMemSnapshot() memSnapshot {
	samples := [3]metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
	}
	metrics.Read(samples[:])
	var snap memSnapshot
	if samples[0].Value.Kind() == metrics.KindUint64 {
		snap.allocBytes = samples[0].Value.Uint64()
	}
	if samples[1].Value.Kind() == metrics.KindUint64 {
		snap.sysBytes = samples[1].Value.Uint64()
	}
	if samples[2].Value.Kind() == metrics.KindUint64 {
		snap.numGC = samples[2].Value.Uint64()
	}
	return snap
}

var (
	TotalQueries   atomic.Uint64
	ActiveSessions atomic.Int64
	StartTime      = time.Now()
)

// Server exposes Prometheus-compatible metrics, Web Dashboard, and health checks.
type Server struct {
	httpServer *http.Server
	port       int
}

// NewServer creates a new telemetry server with Web UI and metrics.
func NewServer(port int, cat *catalog.Catalog) *Server {
	s := &Server{port: port}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/dashboard", HandleDashboardUI)
	mux.HandleFunc("/ui", HandleDashboardUI)
	mux.HandleFunc("/api/stats", HandleAPIStats)
	if cat != nil {
		mux.HandleFunc("/api/tables", HandleAPITables(cat))
	}

	s.httpServer = &http.Server{
		Addr:    fmt.Sprintf(":%d", port),
		Handler: mux,
	}

	return s
}

// Start runs the HTTP telemetry listener in the background.
func (s *Server) Start() error {
	go func() {
		_ = s.httpServer.ListenAndServe()
	}()
	return nil
}

// Stop gracefully stops the telemetry listener.
func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	mem := readMemSnapshot()
	uptimeSeconds := time.Since(StartTime).Seconds()

	var stack [1024]byte
	buf := stack[:0]
	buf = append(buf, "# HELP gosql_uptime_seconds Database engine uptime\n# TYPE gosql_uptime_seconds counter\ngosql_uptime_seconds "...)
	buf = strconv.AppendFloat(buf, uptimeSeconds, 'f', 2, 64)
	buf = append(buf, "\n\n# HELP gosql_queries_total Total SQL queries executed\n# TYPE gosql_queries_total counter\ngosql_queries_total "...)
	buf = strconv.AppendUint(buf, TotalQueries.Load(), 10)
	buf = append(buf, "\n\n# HELP gosql_active_connections Current active client connections\n# TYPE gosql_active_connections gauge\ngosql_active_connections "...)
	buf = strconv.AppendInt(buf, ActiveSessions.Load(), 10)
	buf = append(buf, "\n\n# HELP gosql_memory_alloc_bytes Heap memory allocated\n# TYPE gosql_memory_alloc_bytes gauge\ngosql_memory_alloc_bytes "...)
	buf = strconv.AppendUint(buf, mem.allocBytes, 10)
	buf = append(buf, "\n\n# HELP gosql_goroutines Number of active goroutines\n# TYPE gosql_goroutines gauge\ngosql_goroutines "...)
	buf = strconv.AppendInt(buf, int64(runtime.NumGoroutine()), 10)
	buf = append(buf, '\n')

	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write(buf)
}
