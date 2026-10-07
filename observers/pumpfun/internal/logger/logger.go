package logger

import (
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func New(env string) *zap.Logger {
	var config zap.Config

	if env == "production" {
		config = zap.NewProductionConfig()
		config.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	} else {
		config = zap.NewDevelopmentConfig()
		config.EncoderConfig.EncodeLevel = zapcore.CapitalColorLevelEncoder
	}

	logger, err := config.Build()
	if err != nil {
		// Logger init must NEVER crash the process. Fall back to a basic
		// production logger, and to a no-op logger only if even that fails.
		if fallback, ferr := zap.NewProduction(); ferr == nil {
			fallback.Error("Primary logger build failed, using fallback logger", zap.Error(err))
			return fallback
		}
		return zap.NewNop()
	}

	return logger
}
