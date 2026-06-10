package tools

import (
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

//go:generate mockgen -source=interfaces.go -destination=./tools_mock.go -package=tools

type Logger interface {
	Check(lvl zapcore.Level, msg string) *zapcore.CheckedEntry
	Core() zapcore.Core
	DPanic(msg string, fields ...zap.Field)
	Debug(msg string, fields ...zap.Field)
	Error(msg string, fields ...zap.Field)
	Fatal(msg string, fields ...zap.Field)
	Info(msg string, fields ...zap.Field)
	Level() zapcore.Level
	Log(lvl zapcore.Level, msg string, fields ...zap.Field)
	Name() string
	Named(s string) *zap.Logger
	Panic(msg string, fields ...zap.Field)
	Sugar() *zap.SugaredLogger
	Sync() error
	Warn(msg string, fields ...zap.Field)
	With(fields ...zap.Field) *zap.Logger
	WithOptions(opts ...zap.Option) *zap.Logger
	WithLazy(fields ...zap.Field) *zap.Logger
}
