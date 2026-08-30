package supervisor

import (
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"gosql/pkg/logger"
)

// Watchdog manages resilient process execution with crash dumps and auto-restarts.
type Watchdog struct {
	MaxRestarts int
	Window      time.Duration
	restarts    []time.Time
	mu          sync.Mutex
}

// NewWatchdog creates a process watchdog supervisor.
func NewWatchdog(maxRestarts int, window time.Duration) *Watchdog {
	if maxRestarts <= 0 {
		maxRestarts = 10
	}
	if window <= 0 {
		window = 30 * time.Second
	}
	return &Watchdog{
		MaxRestarts: maxRestarts,
		Window:      window,
	}
}

// Supervise runs the executable as a supervised child process, auto-restarting on unexpected crashes.
func (w *Watchdog) Supervise() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	args := []string{"--child"}
	for _, arg := range os.Args[1:] {
		if arg != "--supervised" && arg != "-supervised" {
			args = append(args, arg)
		}
	}

	restartCount := 0

	for {
		w.mu.Lock()
		now := time.Now()
		// Clean old restart timestamps outside window
		valid := make([]time.Time, 0, len(w.restarts))
		for _, t := range w.restarts {
			if now.Sub(t) < w.Window {
				valid = append(valid, t)
			}
		}
		w.restarts = valid

		if len(w.restarts) >= w.MaxRestarts {
			w.mu.Unlock()
			logger.Error("Crash loop detected (%d crashes within %v). Supervisor terminating.", w.MaxRestarts, w.Window)
			os.Exit(1)
		}
		w.restarts = append(w.restarts, now)
		w.mu.Unlock()

		cmd := exec.Command(os.Args[0], args...)
		cmd.Stdin = os.Stdin
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		if err := cmd.Start(); err != nil {
			logger.Error("Supervisor failed to start child process: %v", err)
			os.Exit(1)
		}

		done := make(chan error, 1)
		go func() {
			done <- cmd.Wait()
		}()

		select {
		case sig := <-sigCh:
			logger.Info("Supervisor received signal (%s). Propagating shutdown to child process...", sig)
			if cmd.Process != nil {
				_ = cmd.Process.Signal(sig)
			}
			// Wait for child to exit gracefully
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				if cmd.Process != nil {
					_ = cmd.Process.Kill()
				}
			}
			logger.Info("GoSQL gracefully shut down. Supervisor exiting.")
			return

		case err := <-done:
			if err == nil {
				// Clean manual exit (exit code 0) - DO NOT restart
				logger.Info("GoSQL gracefully shut down. Supervisor exiting.")
				return
			}

			// Check exit code for non-zero crash
			if exitErr, ok := err.(*exec.ExitError); ok {
				if exitErr.ExitCode() == 0 {
					logger.Info("GoSQL gracefully shut down (exit code 0). Supervisor exiting.")
					return
				}
			}

			restartCount++
			logCrash(err)
			logger.Warn("CRASH DETECTED: GoSQL engine crashed unexpectedly (%v).", err)
			logger.Info("Auto-restarting GoSQL database engine in 250ms (Restart #%d)...", restartCount)
			time.Sleep(250 * time.Millisecond)
		}
	}
}

func logCrash(err error) {
	crashFile := "crash.log"
	f, fileErr := os.OpenFile(crashFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if fileErr != nil {
		return
	}
	defer f.Close()

	entry := fmt.Sprintf("[%s] Crash Event: %v\n", time.Now().Format(time.RFC3339), err)
	_, _ = f.WriteString(entry)
}

// SafeGo runs a function in a protected goroutine with panic recovery.
func SafeGo(name string, fn func()) {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				stack := string(debug.Stack())
				logger.Error("PANIC RECOVERED in goroutine %q: %v\n%s", name, r, stack)
				logCrash(fmt.Errorf("panic in %s: %v\n%s", name, r, stack))
			}
		}()
		fn()
	}()
}
