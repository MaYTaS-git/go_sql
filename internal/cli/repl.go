package cli

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"time"
)

// StartREPL launches an interactive SQL command-line shell session.
func StartREPL(host string, port int, user, database, password string) {
	fmt.Println("=====================================================================")
	fmt.Printf("                   GoSQL Interactive SQL Shell\n")
	fmt.Printf(" [Connected to: %s:%d | Database: %s | User: %s]\n", host, port, database, user)
	fmt.Printf(" Type '\\h' for help, '\\dt' to list tables, or '\\q' to quit.\n")
	fmt.Println("=====================================================================")

	client, err := Connect(host, port, user, database, password)
	if err != nil {
		fmt.Printf("\033[31mError connecting to GoSQL:\033[0m %v\n", err)
		return
	}
	defer client.Close()

	scanner := bufio.NewScanner(os.Stdin)
	var queryBuffer strings.Builder

	for {
		if queryBuffer.Len() == 0 {
			fmt.Printf("%s=# ", database)
		} else {
			fmt.Printf("%s-# ", database)
		}

		if !scanner.Scan() {
			break
		}

		line := strings.TrimSpace(scanner.Text())
		if line == "" && queryBuffer.Len() == 0 {
			continue
		}

		// Handle meta-commands
		if queryBuffer.Len() == 0 && strings.HasPrefix(line, "\\") {
			if handleMetaCommand(client, line) {
				return
			}
			continue
		}

		lowerLine := strings.ToLower(line)
		if queryBuffer.Len() == 0 && (lowerLine == "exit" || lowerLine == "quit" || lowerLine == "q") {
			fmt.Println("Goodbye!")
			return
		}
		if queryBuffer.Len() == 0 && (lowerLine == "clear" || lowerLine == "cls") {
			fmt.Print("\033[H\033[2J")
			continue
		}

		queryBuffer.WriteString(line)
		queryBuffer.WriteString(" ")

		if strings.HasSuffix(line, ";") {
			fullQuery := strings.TrimSpace(queryBuffer.String())
			queryBuffer.Reset()

			res := client.ExecuteQuery(fullQuery)
			if res.Error != nil {
				fmt.Printf("\033[31mERROR:\033[0m %v\n\n", res.Error)
			} else {
				printTabularResult(res)
			}
		}
	}
}

func handleMetaCommand(client *Client, cmd string) bool {
	parts := strings.Fields(cmd)
	switch parts[0] {
	case "\\q":
		fmt.Println("Goodbye!")
		return true

	case "\\h", "\\?":
		printCLIHelp()

	case "\\dt", "\\d":
		if len(parts) > 1 {
			// Describe specific table
			res := client.ExecuteQuery(fmt.Sprintf("SELECT * FROM %s LIMIT 0;", parts[1]))
			if res.Error != nil {
				fmt.Printf("\033[31mERROR:\033[0m %v\n\n", res.Error)
			} else {
				fmt.Printf("Table %q columns: %v\n\n", parts[1], res.Columns)
			}
		} else {
			// List tables
			res := client.ExecuteQuery("SELECT schemaname, tablename FROM pg_tables;")
			if res.Error != nil {
				fmt.Printf("\033[31mERROR:\033[0m %v\n\n", res.Error)
			} else {
				printTabularResult(res)
			}
		}

	default:
		fmt.Printf("Unknown meta-command: %s. Type \\? for help.\n", parts[0])
	}
	return false
}

func printCLIHelp() {
	fmt.Println(`
=====================================================================
                    GoSQL Shell Commands & Shortcuts
=====================================================================
  \dt, \d              : List all tables in current database
  \d <table_name>      : Describe table schema & columns
  \h, \?               : Show this help screen
  \q, exit, quit       : Exit interactive SQL shell
  clear, cls           : Clear screen

SQL Quick Syntax:
  CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR, salary DOUBLE);
  INSERT INTO users VALUES (1, 'Alice', 95000.0);
  SELECT * FROM users WHERE salary > 50000;
=====================================================================`)
}

func printTabularResult(res *QueryResult) {
	if len(res.Columns) == 0 {
		if res.Tag != "" && res.Tag != "EMPTY" {
			fmt.Printf("%s (%v)\n\n", res.Tag, formatDuration(res.Duration))
		}
		return
	}

	// Calculate maximum width per column
	widths := make([]int, len(res.Columns))
	for i, col := range res.Columns {
		widths[i] = len(col)
	}

	for _, row := range res.Rows {
		for i, cell := range row {
			if len(cell) > widths[i] {
				widths[i] = len(cell)
			}
		}
	}

	// Print column header
	var header, divider strings.Builder
	for i, col := range res.Columns {
		if i > 0 {
			header.WriteString(" | ")
			divider.WriteString("-+-")
		}
		header.WriteString(fmt.Sprintf("%-*s", widths[i], col))
		divider.WriteString(strings.Repeat("-", widths[i]))
	}

	fmt.Println(header.String())
	fmt.Println(divider.String())

	// Print rows
	for _, row := range res.Rows {
		var rowStr strings.Builder
		for i, cell := range row {
			if i > 0 {
				rowStr.WriteString(" | ")
			}
			rowStr.WriteString(fmt.Sprintf("%-*s", widths[i], cell))
		}
		fmt.Println(rowStr.String())
	}

	rowCount := len(res.Rows)
	rowWord := "rows"
	if rowCount == 1 {
		rowWord = "row"
	}
	fmt.Printf("(%d %s, %s)\n\n", rowCount, rowWord, formatDuration(res.Duration))
}

func formatDuration(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%.2fµs", float64(d.Nanoseconds())/1000.0)
	}
	return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000.0)
}
