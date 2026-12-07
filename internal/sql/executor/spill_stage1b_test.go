package executor

import (
	"fmt"
	"math"
	"testing"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

func buildSpillTestRows(n, uniq int) ([]catalog.Column, [][]any) {
	schema := []catalog.Column{
		{ID: 1, Name: "id", Type: catalog.TypeInt64},
		{ID: 2, Name: "grp", Type: catalog.TypeInt64},
		{ID: 3, Name: "tag", Type: catalog.TypeString},
		{ID: 4, Name: "val", Type: catalog.TypeFloat64},
	}
	rows := make([][]any, n)
	for i := 0; i < n; i++ {
		g := int64(i % uniq)
		rows[i] = []any{int64(i + 1), g, fmt.Sprintf("k_%04d", g), float64((i%50)+1) * 0.5}
	}
	return schema, rows
}

func collectExecRows(t *testing.T, ex Executor) [][]any {
	t.Helper()
	if err := ex.Init(); err != nil {
		t.Fatal(err)
	}
	defer ex.Close()
	var out [][]any
	for {
		ch, err := ex.Next()
		if err != nil {
			t.Fatal(err)
		}
		if ch == nil {
			break
		}
		for i := 0; i < ch.Length; i++ {
			r := make([]any, len(ex.Schema()))
			ch.GetRow(i, r)
			CloneRowStrings(r)
			out = append(out, r)
		}
	}
	return out
}

func TestByteCappedColumnCacheLRUAndEviction(t *testing.T) {
	cc := NewColumnCache()
	cc.SetMaxBytes(80 * 1024)
	cols := []catalog.Column{
		{ID: 1, Name: "id", Type: catalog.TypeInt64},
		{ID: 2, Name: "s", Type: catalog.TypeString},
	}
	ch := AllocChunk(cols)
	defer FreeChunk(ch)
	for i := 0; i < DefaultBatchSize; i++ {
		ch.AppendRow([]any{int64(i), "payload_padding_0123456789"})
	}
	c1 := []cachedChunk{cloneChunkForCache(ch, nil)}
	c2 := []cachedChunk{cloneChunkForCache(ch, nil)}
	c3 := []cachedChunk{cloneChunkForCache(ch, nil)}

	cc.PutSnapshot(1, 1001, 1, 10, 2, nil, c1, DefaultBatchSize)
	cc.PutSnapshot(1, 1002, 1, 10, 2, nil, c2, DefaultBatchSize)
	if cc.TotalBytes() > 80*1024 {
		t.Fatalf("expected LRU eviction <= 80KB, got %d", cc.TotalBytes())
	}
	// Put another snapshot; ensure cache stays strictly bounded within budget.
	cc.PutSnapshot(1, 1003, 1, 10, 2, nil, c3, DefaultBatchSize)
	if cc.TotalBytes() > 80*1024 {
		t.Fatalf("cache exceeded budget after PutSnapshot: %d > %d", cc.TotalBytes(), 80*1024)
	}
}

func TestSpillableSortJoinDistinctAndGroupBy(t *testing.T) {
	prev := QuerySpillBudget()
	SetQuerySpillBudget(16 * 1024)
	defer SetQuerySpillBudget(prev)

	const n = 2200
	schema, rows := buildSpillTestRows(n, 450)

	// 1. External Sort Spill (DESC on tag)
	sortEx := NewSortExecutor(&ValuesExecutor{schema: schema, rows: rows}, []parser.OrderByItem{
		{Expr: &parser.ColumnRefExpr{Name: "tag"}, Desc: true},
	})
	sorted := collectExecRows(t, sortEx)
	if len(sorted) != n {
		t.Fatalf("spill sort len=%d want %d", len(sorted), n)
	}
	for i := 1; i < len(sorted); i++ {
		if sorted[i-1][2].(string) < sorted[i][2].(string) {
			t.Fatalf("spill sort out of order at %d: %q < %q", i, sorted[i-1][2], sorted[i][2])
		}
	}

	// 2. Grace Hash Join Spill (INNER + LEFT)
	dimSchema := []catalog.Column{
		{ID: 1, Name: "d_id", Type: catalog.TypeInt64},
		{ID: 2, Name: "d_tag", Type: catalog.TypeString},
	}
	dimRows := make([][]any, 500)
	for i := range dimRows {
		dimRows[i] = []any{int64(i), fmt.Sprintf("dim_%d", i)}
	}
	joinEx := NewTypedHashJoinExecutor(
		&ValuesExecutor{schema: schema, rows: rows},
		&ValuesExecutor{schema: dimSchema, rows: dimRows},
		"INNER",
		&parser.ColumnRefExpr{Name: "grp"},
		&parser.ColumnRefExpr{Name: "d_id"},
	)
	joined := collectExecRows(t, joinEx)
	if len(joined) != n {
		t.Fatalf("grace join count=%d want %d", len(joined), n)
	}

	leftExtra := append([][]any{}, rows...)
	leftExtra = append(leftExtra, []any{int64(99999), int64(9999), "miss", 1.0})
	leftJoinEx := NewTypedHashJoinExecutor(
		&ValuesExecutor{schema: schema, rows: leftExtra},
		&ValuesExecutor{schema: dimSchema, rows: dimRows},
		"LEFT",
		&parser.ColumnRefExpr{Name: "grp"},
		&parser.ColumnRefExpr{Name: "d_id"},
	)
	leftJoined := collectExecRows(t, leftJoinEx)
	if len(leftJoined) != n+1 {
		t.Fatalf("grace left join count=%d want %d", len(leftJoined), n+1)
	}

	// 3. Spillable DISTINCT
	distSchema := []catalog.Column{{ID: 1, Name: "grp", Type: catalog.TypeInt64}}
	distRows := make([][]any, n)
	for i := range distRows {
		distRows[i] = []any{rows[i][1]}
	}
	distEx := NewDistinctExecutor(&ValuesExecutor{schema: distSchema, rows: distRows})
	distOut := collectExecRows(t, distEx)
	if len(distOut) != 450 {
		t.Fatalf("spill distinct count=%d want 450", len(distOut))
	}

	// 4. Spillable GROUP BY (fastGroup path + SUM)
	aggEx := NewAggregateExecutor(
		&ValuesExecutor{schema: schema, rows: rows},
		[]parser.Expression{&parser.ColumnRefExpr{Name: "grp"}},
		[]parser.SelectItem{
			{Expr: &parser.ColumnRefExpr{Name: "grp"}},
			{Expr: &parser.FuncCallExpr{Name: "COUNT", IsStar: true}},
			{Expr: &parser.FuncCallExpr{Name: "SUM", Args: []parser.Expression{&parser.ColumnRefExpr{Name: "val"}}}},
		},
	)
	aggOut := collectExecRows(t, aggEx)
	if len(aggOut) != 450 {
		t.Fatalf("spill group agg count=%d want 450", len(aggOut))
	}
	wantCount := make(map[int64]int64, 450)
	wantSum := make(map[int64]float64, 450)
	for _, r := range rows {
		g := r[1].(int64)
		wantCount[g]++
		wantSum[g] += r[3].(float64)
	}
	for _, r := range aggOut {
		g := r[0].(int64)
		gotCnt := r[1].(int64)
		gotSum := r[2].(float64)
		if gotCnt != wantCount[g] || math.Abs(gotSum-wantSum[g]) > 1e-6 {
			t.Fatalf("spill group %d mismatch: got cnt=%d sum=%f want cnt=%d sum=%f", g, gotCnt, gotSum, wantCount[g], wantSum[g])
		}
	}
}
