package executor

import (
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"

	"gosql/internal/catalog"
)

const gracePartitions = 16

type graceHashState struct {
	dir         string
	isInt       bool
	isLeftJoin  bool
	buildIsLeft bool
	buildCols   int
	probeCols   int
	buildKeyCol int
	probeKeyCol int
	partIdx     int
	bInt        map[int64][][]any
	bStr        map[string][][]any
	probeReader *spillRowReader
	curProbeRow []any
	curMatches  [][]any
	matchPos    int
	inMatch     bool
}

func newGraceHashState(isInt, isLeft, buildIsLeft bool, buildCols, probeCols, buildKeyCol, probeKeyCol int) (*graceHashState, error) {
	dir, err := os.MkdirTemp("", "gosql_join_*")
	if err != nil {
		return nil, err
	}
	return &graceHashState{
		dir:         dir,
		isInt:       isInt,
		isLeftJoin:  isLeft,
		buildIsLeft: buildIsLeft,
		buildCols:   buildCols,
		probeCols:   probeCols,
		buildKeyCol: buildKeyCol,
		probeKeyCol: probeKeyCol,
	}, nil
}

func (g *graceHashState) partPath(prefix string, p int) string {
	return filepath.Join(g.dir, fmt.Sprintf("%s_%d.bin", prefix, p))
}

func joinBucketForVal(isInt bool, val any) int {
	if val == nil {
		return 0
	}
	h := fnv.New64a()
	if isInt {
		v, _ := val.(int64)
		var b [8]byte
		for i := 0; i < 8; i++ {
			b[i] = byte(v >> (i * 8))
		}
		_, _ = h.Write(b[:])
	} else {
		s, _ := val.(string)
		_, _ = h.Write([]byte(s))
	}
	return int(h.Sum64() & (gracePartitions - 1))
}

func (g *graceHashState) spillStream(prefix string, chunks []*BatchChunk, exec Executor, keyCol, nCols int) error {
	writers := make([]*spillRowWriter, gracePartitions)
	for p := 0; p < gracePartitions; p++ {
		w, err := newSpillRowWriter(g.partPath(prefix, p))
		if err != nil {
			for j := 0; j < p; j++ {
				_ = writers[j].close()
			}
			return err
		}
		writers[p] = w
	}
	defer func() {
		for _, w := range writers {
			_ = w.close()
		}
	}()

	rowBuf := make([]any, nCols)
	writeChunk := func(ch *BatchChunk) error {
		for i := 0; i < ch.Length; i++ {
			ch.GetRow(i, rowBuf)
			p := joinBucketForVal(g.isInt, rowBuf[keyCol])
			if err := writers[p].writeRow(rowBuf); err != nil {
				return err
			}
		}
		return nil
	}
	for _, ch := range chunks {
		if err := writeChunk(ch); err != nil {
			return err
		}
	}
	if exec != nil {
		for {
			ch, err := exec.Next()
			if err != nil {
				return err
			}
			if ch == nil {
				break
			}
			if err := writeChunk(ch); err != nil {
				return err
			}
		}
	}
	return nil
}

func (g *graceHashState) loadPartition(p int) (bool, error) {
	if g.probeReader != nil {
		_ = g.probeReader.close()
		g.probeReader = nil
	}
	g.bInt = nil
	g.bStr = nil
	g.inMatch = false

	br, err := newSpillRowReader(g.partPath("build", p))
	if err != nil {
		return false, err
	}
	if g.isInt {
		g.bInt = make(map[int64][][]any)
	} else {
		g.bStr = make(map[string][][]any)
	}
	for {
		row, err := br.readRow(g.buildCols)
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = br.close()
			return false, err
		}
		kv := row[g.buildKeyCol]
		if kv == nil {
			continue
		}
		if g.isInt {
			k, _ := kv.(int64)
			g.bInt[k] = append(g.bInt[k], row)
		} else {
			k, _ := kv.(string)
			g.bStr[k] = append(g.bStr[k], row)
		}
	}
	_ = br.close()

	pr, err := newSpillRowReader(g.partPath("probe", p))
	if err != nil {
		return false, err
	}
	g.probeReader = pr
	return true, nil
}

func (g *graceHashState) nextChunk(h *HashJoinExecutor) (*BatchChunk, error) {
	if h.outChunk == nil {
		h.outChunk = AllocChunk(h.schema)
	} else {
		h.outChunk.Reset()
	}
	outRow := make([]any, h.leftWidth+h.rightWidth)

	for h.outChunk.Length < h.outChunk.Capacity {
		if !g.inMatch {
			for g.probeReader == nil {
				if g.partIdx >= gracePartitions {
					break
				}
				ok, err := g.loadPartition(g.partIdx)
				g.partIdx++
				if err != nil {
					return nil, err
				}
				if !ok {
					return nil, nil
				}
			}
			if g.probeReader == nil {
				break
			}
			pRow, err := g.probeReader.readRow(g.probeCols)
			if err == io.EOF {
				_ = g.probeReader.close()
				g.probeReader = nil
				continue
			}
			if err != nil {
				return nil, err
			}
			g.curProbeRow = pRow
			kv := pRow[g.probeKeyCol]
			g.curMatches = nil
			if kv != nil {
				if g.isInt {
					k, _ := kv.(int64)
					g.curMatches = g.bInt[k]
				} else {
					k, _ := kv.(string)
					g.curMatches = g.bStr[k]
				}
			}
			g.matchPos = 0
			g.inMatch = true
			if len(g.curMatches) == 0 {
				if g.isLeftJoin {
					copy(outRow[:h.leftWidth], pRow)
					for i := 0; i < h.rightWidth; i++ {
						outRow[h.leftWidth+i] = nil
					}
					h.outChunk.AppendRow(outRow)
				}
				g.inMatch = false
				continue
			}
		}

		for g.matchPos < len(g.curMatches) && h.outChunk.Length < h.outChunk.Capacity {
			bRow := g.curMatches[g.matchPos]
			g.matchPos++
			if g.buildIsLeft {
				copy(outRow[:h.leftWidth], bRow)
				copy(outRow[h.leftWidth:], g.curProbeRow)
			} else {
				copy(outRow[:h.leftWidth], g.curProbeRow)
				copy(outRow[h.leftWidth:], bRow)
			}
			h.outChunk.AppendRow(outRow)
		}
		if g.matchPos >= len(g.curMatches) {
			g.inMatch = false
		}
	}

	if h.outChunk.Length == 0 {
		return nil, nil
	}
	return h.outChunk, nil
}

func (g *graceHashState) close() {
	if g == nil {
		return
	}
	if g.probeReader != nil {
		_ = g.probeReader.close()
		g.probeReader = nil
	}
	g.bInt = nil
	g.bStr = nil
	if g.dir != "" {
		_ = os.RemoveAll(g.dir)
	}
}

var _ = catalog.TypeInt64
