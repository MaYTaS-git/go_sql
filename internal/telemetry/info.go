package telemetry

import (
	"fmt"
	"runtime"
)

// EngineVersion and build metadata constants.
const (
	EngineName    = "GoSQL Database Engine"
	EngineVersion = "1.0.0"
	PGWireVersion = "PostgreSQL 16.0"
)

// PrintBanner outputs the system startup banner.
func PrintBanner(host string, port int, dataDir string) {
	banner := `
   ______       _____ ____    __ 
  / ____/___   / ___// __ \  / / 
 / / __/ __ \  \__ \/ / / / / /  
/ /_/ / /_/ / ___/ / /_/ / / /___
\____/\____/ /____/\___\_\/_____/
  High-Performance Pure-Go SQL Engine
`
	fmt.Print(banner)
	fmt.Printf(" [Version: %s | Protocol: %s]\n", EngineVersion, PGWireVersion)
	fmt.Printf(" [Architecture: %s/%s | Go Version: %s]\n", runtime.GOOS, runtime.GOARCH, runtime.Version())
	fmt.Printf(" [Listening on: %s:%d | Data Dir: %s]\n\n", host, port, dataDir)
}
