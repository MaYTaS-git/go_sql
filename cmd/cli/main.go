package main

import (
	"flag"

	"gosql/internal/cli"
)

func main() {
	host := flag.String("host", "127.0.0.1", "GoSQL server host")
	port := flag.Int("port", 5432, "GoSQL server port")
	user := flag.String("user", "postgres", "Database user")
	database := flag.String("database", "postgres", "Database name")
	password := flag.String("password", "postgres", "User password")
	flag.Parse()

	cli.StartREPL(*host, *port, *user, *database, *password)
}
