package telemetry

import (
	"encoding/json"
	"net/http"
	"runtime"
	"sync"
	"time"

	"gosql/internal/catalog"
)

// HandleDashboardUI serves the embedded developer web dashboard.
func HandleDashboardUI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(dashboardHTML))
}

// HandleAPIStats returns live JSON telemetry metrics.
func HandleAPIStats(w http.ResponseWriter, r *http.Request) {
	mem := readMemSnapshot()

	data := map[string]any{
		"engine":          EngineName,
		"version":         EngineVersion,
		"uptime_seconds":  time.Since(StartTime).Seconds(),
		"uptime_human":    time.Since(StartTime).Round(time.Second).String(),
		"total_queries":   TotalQueries.Load(),
		"active_sessions": ActiveSessions.Load(),
		"alloc_mb":        float64(mem.allocBytes) / (1024 * 1024),
		"sys_mb":          float64(mem.sysBytes) / (1024 * 1024),
		"num_gc":          mem.numGC,
		"num_goroutines":  runtime.NumGoroutine(),
		"arch":            runtime.GOOS + "/" + runtime.GOARCH,
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(data)
}

// HandleAPITables returns database schema information in JSON.
func HandleAPITables(cat *catalog.Catalog) http.HandlerFunc {
	type TableInfo struct {
		Name    string           `json:"name"`
		Columns []catalog.Column `json:"columns"`
		Indexes []catalog.Index  `json:"indexes"`
	}
	var (
		mu          sync.RWMutex
		cachedEpoch uint64
		cachedJSON  []byte
		hasCached   bool
	)
	return func(w http.ResponseWriter, r *http.Request) {
		epoch := cat.Epoch()
		mu.RLock()
		if hasCached && cachedEpoch == epoch {
			payload := cachedJSON
			mu.RUnlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(payload)
			return
		}
		mu.RUnlock()

		tables, _ := cat.ListTables("postgres")
		list := make([]TableInfo, 0, len(tables))
		for _, name := range tables {
			tbl, err := cat.GetTable("postgres", name)
			if err != nil {
				continue
			}
			list = append(list, TableInfo{
				Name:    tbl.Name,
				Columns: tbl.Columns,
				Indexes: tbl.Indexes,
			})
		}
		payload, _ := json.Marshal(map[string]any{"tables": list})

		mu.Lock()
		cachedEpoch = epoch
		cachedJSON = payload
		hasCached = true
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload)
	}
}

const dashboardHTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>GoSQL Engine Web Dashboard</title>
  <style>
    :root { --bg: #0f172a; --panel: #1e293b; --text: #f8fafc; --accent: #38bdf8; --border: #334155; --green: #4ade80; }
    * { box-sizing: border-box; margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, monospace; }
    body { background: var(--bg); color: var(--text); padding: 24px; }
    .header { display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid var(--border); padding-bottom: 16px; margin-bottom: 24px; }
    .title { font-size: 24px; font-weight: 700; color: var(--accent); }
    .badge { background: #0284c7; color: white; padding: 4px 12px; border-radius: 9999px; font-size: 13px; font-weight: 600; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 16px; margin-bottom: 24px; }
    .card { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 16px; }
    .card-label { font-size: 12px; color: #94a3b8; text-transform: uppercase; letter-spacing: 0.05em; margin-bottom: 8px; }
    .card-val { font-size: 24px; font-weight: 700; color: #fff; }
    .section { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 20px; margin-bottom: 24px; }
    .section-title { font-size: 16px; font-weight: 600; margin-bottom: 16px; color: var(--accent); }
    table { width: 100%; border-collapse: collapse; text-align: left; }
    th, td { padding: 10px 14px; border-bottom: 1px solid var(--border); font-size: 14px; }
    th { color: #94a3b8; font-weight: 600; background: #0f172a; }
    .tag { display: inline-block; background: #334155; color: #cbd5e1; padding: 2px 8px; border-radius: 4px; font-size: 12px; }
    .pk { background: #166534; color: #86efac; font-weight: 600; }
  </style>
</head>
<body>
  <div class="header">
    <div class="title">⚡ GoSQL Database Engine</div>
    <span class="badge" id="statusBadge">ONLINE (v1.0.0)</span>
  </div>

  <div class="grid">
    <div class="card"><div class="card-label">Engine Uptime</div><div class="card-val" id="uptime">-</div></div>
    <div class="card"><div class="card-label">Total Queries Executed</div><div class="card-val" id="queries">-</div></div>
    <div class="card"><div class="card-label">Active Connections</div><div class="card-val" id="conns">-</div></div>
    <div class="card"><div class="card-label">Allocated Memory</div><div class="card-val" id="ram">-</div></div>
    <div class="card"><div class="card-label">Active Goroutines</div><div class="card-val" id="goroutines">-</div></div>
  </div>

  <div class="section">
    <div class="section-title">📂 Database Tables & Schema</div>
    <div id="tableList">Loading tables...</div>
  </div>

  <script>
    async function refresh() {
      try {
        const res = await fetch('/api/stats');
        const s = await res.json();
        document.getElementById('uptime').innerText = s.uptime_human;
        document.getElementById('queries').innerText = Number(s.total_queries).toLocaleString();
        document.getElementById('conns').innerText = s.active_sessions;
        document.getElementById('ram').innerText = s.alloc_mb.toFixed(2) + ' MB';
        document.getElementById('goroutines').innerText = s.num_goroutines;

        const tblRes = await fetch('/api/tables');
        const t = await tblRes.json();
        if (t.tables && t.tables.length > 0) {
          let html = '<table><thead><tr><th>Table</th><th>Columns</th><th>Indexes</th></tr></thead><tbody>';
          for (const tbl of t.tables) {
            const cols = tbl.columns.map(c => '<span class="tag ' + (c.is_primary_key ? 'pk' : '') + '">' + c.name + ' (' + c.type + ')' + '</span>').join(' ');
            const idxs = tbl.indexes ? tbl.indexes.map(i => '<span class="tag">' + i.name + '</span>').join(' ') : 'None';
            html += '<tr><td><strong>' + tbl.name + '</strong></td><td>' + cols + '</td><td>' + idxs + '</td></tr>';
          }
          html += '</tbody></table>';
          document.getElementById('tableList').innerHTML = html;
        } else {
          document.getElementById('tableList').innerHTML = '<p style="color:#94a3b8;">No tables found in database. Connect via CLI or psql to create tables.</p>';
        }
      } catch (e) {
        console.error(e);
      }
    }
    refresh();
    setInterval(refresh, 2000);
  </script>
</body>
</html>`
