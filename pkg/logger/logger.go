package logger

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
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
	mu     sync.Mutex
	level  atomic.Int32
	writer io.Writer
}

var logBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 256)
		return &b
	},
}

// Global logger instance.
var DefaultLogger = New(os.Stdout, LevelInfo)

// New creates a new Logger.
func New(w io.Writer, level Level) *Logger {
	l := &Logger{writer: w}
	l.level.Store(int32(level))
	return l
}

// SetLevel dynamically updates the logging level at runtime.
func (l *Logger) SetLevel(level Level) {
	l.level.Store(int32(level))
}

// GetLevel returns the current active log level.
func (l *Logger) GetLevel() Level {
	return Level(l.level.Load())
}

func (l *Logger) log(level Level, tag, color, format string, args ...any) {
	if int32(level) < l.level.Load() {
		return
	}
	bp := logBufPool.Get().(*[]byte)
	buf := time.Now().AppendFormat((*bp)[:0], "2006/01/02 15:04:05")
	buf = append(buf, " \033["...)
	buf = append(buf, color...)
	buf = append(buf, "m["...)
	buf = append(buf, tag...)
	buf = append(buf, "]\033[0m "...)
	if len(args) == 0 {
		buf = append(buf, format...)
	} else {
		buf = fmt.Appendf(buf, format, args...)
	}
	buf = append(buf, '\n')

	l.mu.Lock()
	_, _ = l.writer.Write(buf)
	l.mu.Unlock()

	if cap(buf) <= 8192 {
		*bp = buf[:0]
		logBufPool.Put(bp)
	}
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
