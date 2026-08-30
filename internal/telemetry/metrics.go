package telemetry

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"sync/atomic"
	"time"

	"gosql/internal/catalog"
)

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
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	uptimeSeconds := time.Since(StartTime).Seconds()

	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# HELP gosql_uptime_seconds Database engine uptime\n")
	fmt.Fprintf(w, "# TYPE gosql_uptime_seconds counter\n")
	fmt.Fprintf(w, "gosql_uptime_seconds %.2f\n\n", uptimeSeconds)

	fmt.Fprintf(w, "# HELP gosql_queries_total Total SQL queries executed\n")
	fmt.Fprintf(w, "# TYPE gosql_queries_total counter\n")
	fmt.Fprintf(w, "gosql_queries_total %d\n\n", TotalQueries.Load())

	fmt.Fprintf(w, "# HELP gosql_active_connections Current active client connections\n")
	fmt.Fprintf(w, "# TYPE gosql_active_connections gauge\n")
	fmt.Fprintf(w, "gosql_active_connections %d\n\n", ActiveSessions.Load())

	fmt.Fprintf(w, "# HELP gosql_memory_alloc_bytes Heap memory allocated\n")
	fmt.Fprintf(w, "# TYPE gosql_memory_alloc_bytes gauge\n")
	fmt.Fprintf(w, "gosql_memory_alloc_bytes %d\n\n", mem.Alloc)

	fmt.Fprintf(w, "# HELP gosql_goroutines Number of active goroutines\n")
	fmt.Fprintf(w, "# TYPE gosql_goroutines gauge\n")
	fmt.Fprintf(w, "gosql_goroutines %d\n", runtime.NumGoroutine())
}
