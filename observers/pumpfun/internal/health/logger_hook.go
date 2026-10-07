package health

import (
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// AttachToLogger оборачивает существующий zap.Logger так, что каждый ERROR-уровень
// автоматически инкрементит error counter в Server.
//
// Использование:
//
//	healthSrv := health.NewServer(rawLogger)
//	logger := healthSrv.AttachToLogger(rawLogger)
//	// дальше используем logger везде вместо rawLogger
//
// Это даёт нам автоматический учёт всех log.Error() в коде, без необходимости
// руками вызывать healthSrv.RecordError() в каждом месте ошибки.
//
// WARNING (zap.WarnLevel) НЕ считаем — это не ошибка, а предупреждение.
// FATAL (zap.FatalLevel) считаем тоже, потому что это ошибка перед panic'ом.
func (s *Server) AttachToLogger(base *zap.Logger) *zap.Logger {
	return base.WithOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		return &errorCountingCore{
			inner:  core,
			server: s,
		}
	}))
}

// errorCountingCore — обёртка над zapcore.Core, которая инкрементит счётчик
// при каждом ERROR/FATAL/DPANIC/PANIC entry.
//
// Реализуем все методы zapcore.Core явно (без embedding), чтобы Check корректно
// возвращал именно нашу обёртку — иначе Write пойдёт на оригинальный core
// и счётчик не сработает.
type errorCountingCore struct {
	inner  zapcore.Core
	server *Server
}

func (c *errorCountingCore) Enabled(lvl zapcore.Level) bool {
	return c.inner.Enabled(lvl)
}

func (c *errorCountingCore) With(fields []zapcore.Field) zapcore.Core {
	return &errorCountingCore{
		inner:  c.inner.With(fields),
		server: c.server,
	}
}

func (c *errorCountingCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(ent.Level) {
		return ce.AddCore(ent, c)
	}
	return ce
}

func (c *errorCountingCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	// Считаем всё что >= ErrorLevel: Error, DPanic, Panic, Fatal
	if ent.Level >= zapcore.ErrorLevel {
		c.server.RecordError()
	}
	return c.inner.Write(ent, fields)
}

func (c *errorCountingCore) Sync() error {
	return c.inner.Sync()
}