package parser

import (
	"fmt"
	"strings"
)

// DevError provides rich, actionable diagnostics with source code snippets and typo hints.
type DevError struct {
	Code       string // SQLSTATE (e.g. 42P01, 42703, 42601)
	Message    string
	Detail     string
	Hint       string
	Position   int
	Query      string
	Suggestion string
}

func (e *DevError) Error() string {
	var sb strings.Builder
	sb.WriteString(e.Message)

	if e.Suggestion != "" {
		sb.WriteString(fmt.Sprintf("\nHint: Did you mean %q?", e.Suggestion))
	} else if e.Hint != "" {
		sb.WriteString(fmt.Sprintf("\nHint: %s", e.Hint))
	}

	if e.Detail != "" {
		sb.WriteString(fmt.Sprintf("\nDetail: %s", e.Detail))
	}

	if e.Query != "" && e.Position >= 0 && e.Position < len(e.Query) {
		snippet := formatSnippet(e.Query, e.Position)
		sb.WriteString("\n\n" + snippet)
	}

	return sb.String()
}

func formatSnippet(query string, pos int) string {
	lines := strings.Split(query, "\n")
	charCount := 0
	lineIdx := 0
	colIdx := pos

	for i, line := range lines {
		if charCount+len(line)+1 > pos {
			lineIdx = i
			colIdx = pos - charCount
			break
		}
		charCount += len(line) + 1
	}

	targetLine := ""
	if lineIdx < len(lines) {
		targetLine = lines[lineIdx]
	}

	pointer := strings.Repeat(" ", colIdx) + "^^^"
	return fmt.Sprintf("  Line %d:\n    %s\n    %s", lineIdx+1, targetLine, pointer)
}

// FindClosestMatch finds the string in candidates with the smallest Levenshtein edit distance.
func FindClosestMatch(target string, candidates []string) string {
	target = strings.ToLower(target)
	bestMatch := ""
	minDist := 3 // max allowed edit distance for typo suggestion

	for _, cand := range candidates {
		cLower := strings.ToLower(cand)
		dist := levenshteinDistance(target, cLower)
		if dist < minDist {
			minDist = dist
			bestMatch = cand
		}
	}
	return bestMatch
}

func levenshteinDistance(s, t string) int {
	d := make([][]int, len(s)+1)
	for i := range d {
		d[i] = make([]int, len(t)+1)
		d[i][0] = i
	}
	for j := range d[0] {
		d[0][j] = j
	}

	for i := 1; i <= len(s); i++ {
		for j := 1; j <= len(t); j++ {
			cost := 1
			if s[i-1] == t[j-1] {
				cost = 0
			}
			d[i][j] = min(
				d[i-1][j]+1,      // deletion
				d[i][j-1]+1,      // insertion
				d[i-1][j-1]+cost, // substitution
			)
		}
	}
	return d[len(s)][len(t)]
}

func min(a, b, c int) int {
	if a < b && a < c {
		return a
	}
	if b < c {
		return b
	}
	return c
}
