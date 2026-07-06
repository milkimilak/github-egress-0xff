package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

type Logger struct {
	json  bool
	level logLevel
	mu    sync.Mutex
	out   *log.Logger
}

type logLevel int

const (
	levelDebug logLevel = iota
	levelInfo
	levelWarn
	levelError
)

func NewLogger(cfg LoggingConfig) *Logger {
	return &Logger{
		json:  cfg.JSON,
		level: parseLogLevel(cfg.Level),
		out:   log.New(os.Stdout, "", 0),
	}
}

func parseLogLevel(value string) logLevel {
	switch strings.ToLower(value) {
	case "debug":
		return levelDebug
	case "warn", "warning":
		return levelWarn
	case "error":
		return levelError
	default:
		return levelInfo
	}
}

func (l *Logger) Debug(event string, fields ...any) {
	l.log(levelDebug, "debug", event, fields...)
}

func (l *Logger) Info(event string, fields ...any) {
	l.log(levelInfo, "info", event, fields...)
}

func (l *Logger) Warn(event string, fields ...any) {
	l.log(levelWarn, "warn", event, fields...)
}

func (l *Logger) Error(event string, fields ...any) {
	l.log(levelError, "error", event, fields...)
}

func (l *Logger) log(level logLevel, levelName, event string, fields ...any) {
	if level < l.level {
		return
	}
	values := map[string]any{
		"ts":    time.Now().UTC().Format(time.RFC3339),
		"level": levelName,
		"event": event,
	}
	for i := 0; i+1 < len(fields); i += 2 {
		key, ok := fields[i].(string)
		if !ok || key == "" {
			continue
		}
		values[key] = redactField(key, fields[i+1])
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.json {
		data, err := json.Marshal(values)
		if err != nil {
			l.out.Printf("ts=%s level=error event=log_marshal_error error=%q", time.Now().UTC().Format(time.RFC3339), err.Error())
			return
		}
		l.out.Print(string(data))
		return
	}

	var b strings.Builder
	b.WriteString("ts=")
	b.WriteString(values["ts"].(string))
	b.WriteString(" level=")
	b.WriteString(levelName)
	b.WriteString(" event=")
	b.WriteString(event)
	for i := 0; i+1 < len(fields); i += 2 {
		key, ok := fields[i].(string)
		if !ok || key == "" {
			continue
		}
		b.WriteByte(' ')
		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(formatLogValue(redactField(key, fields[i+1])))
	}
	l.out.Print(b.String())
}

func redactField(key string, value any) any {
	lower := strings.ToLower(key)
	if strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "authorization") || strings.Contains(lower, "password") {
		if value == nil || fmt.Sprint(value) == "" {
			return ""
		}
		return "[redacted]"
	}
	return value
}

func formatLogValue(value any) string {
	switch v := value.(type) {
	case string:
		if v == "" {
			return `""`
		}
		if strings.ContainsAny(v, " \t\n\r\"") {
			return fmt.Sprintf("%q", v)
		}
		return v
	case fmt.Stringer:
		return formatLogValue(v.String())
	default:
		return fmt.Sprint(v)
	}
}
