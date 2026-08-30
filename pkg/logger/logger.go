package logger

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

// Level represents logging severity level.
type Level int

const (
	LevelDebug Level = iota
	LevelInfo
	LevelWarn
	LevelError
)

func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	default:
		return "INFO"
	}
}

// ParseLevel parses a string into a Level.
func ParseLevel(lvlStr string) Level {
	switch strings.ToUpper(strings.TrimSpace(lvlStr)) {
	case "DEBUG":
		return LevelDebug
	case "INFO":
		return LevelInfo
	case "WARN", "WARNING":
		return LevelWarn
	case "ERROR", "ERR":
		return LevelError
	default:
		return LevelInfo
	}
}

// Logger provides structured, leveled, and colorized logging.
type Logger struct {
	mu     sync.RWMutex
	level  Level
	writer io.Writer
}

// Global logger instance.
var DefaultLogger = New(os.Stdout, LevelInfo)

// New creates a new Logger.
func New(w io.Writer, level Level) *Logger {
	return &Logger{
		writer: w,
		level:  level,
	}
}

// SetLevel dynamically updates the logging level at runtime.
func (l *Logger) SetLevel(level Level) {
	l.mu.Lock()
	l.level = level
	l.mu.Unlock()
}

// GetLevel returns the current active log level.
func (l *Logger) GetLevel() Level {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.level
}

func (l *Logger) log(level Level, tag, color, format string, args ...any) {
	l.mu.RLock()
	if level < l.level {
		l.mu.RUnlock()
		return
	}
	w := l.writer
	l.mu.RUnlock()

	ts := time.Now().Format("2006/01/02 15:04:05")
	msg := fmt.Sprintf(format, args...)

	// ANSI color codes: Reset=\033[0m
	output := fmt.Sprintf("%s \033[%sm[%s]\033[0m %s\n", ts, color, tag, msg)

	l.mu.Lock()
	_, _ = fmt.Fprint(w, output)
	l.mu.Unlock()
}

// Debug logs debug messages (Cyan).
func (l *Logger) Debug(format string, args ...any) {
	l.log(LevelDebug, "DEBUG", "36", format, args...)
}

// Info logs info messages (Green).
func (l *Logger) Info(format string, args ...any) {
	l.log(LevelInfo, "INFO", "32", format, args...)
}

// Warn logs warning messages (Yellow).
func (l *Logger) Warn(format string, args ...any) {
	l.log(LevelWarn, "WARN", "33", format, args...)
}

// Error logs error messages (Red).
func (l *Logger) Error(format string, args ...any) {
	l.log(LevelError, "ERROR", "31", format, args...)
}

// Global convenience helpers using DefaultLogger:

func SetLevel(level Level) {
	DefaultLogger.SetLevel(level)
}

func GetLevel() Level {
	return DefaultLogger.GetLevel()
}

func Debug(format string, args ...any) {
	DefaultLogger.Debug(format, args...)
}

func Info(format string, args ...any) {
	DefaultLogger.Info(format, args...)
}

func Warn(format string, args ...any) {
	DefaultLogger.Warn(format, args...)
}

func Error(format string, args ...any) {
	DefaultLogger.Error(format, args...)
}
