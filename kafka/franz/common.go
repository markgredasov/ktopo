package kafkafranz

import (
	"context"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/markgredasov/ktopo/kafka"
)

func commonOpts(cfg kafka.Config, logger *slog.Logger) []kgo.Opt {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.WithLogger(slogAdapter{log: logger}),
	}

	return opts
}

func (a slogAdapter) Level() kgo.LogLevel {
	ctx := context.Background()

	switch {
	case a.log.Enabled(ctx, slog.LevelDebug):
		return kgo.LogLevelDebug
	case a.log.Enabled(ctx, slog.LevelInfo):
		return kgo.LogLevelInfo
	case a.log.Enabled(ctx, slog.LevelWarn):
		return kgo.LogLevelWarn
	default:
		return kgo.LogLevelError
	}
}

func (a slogAdapter) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	a.log.Log(context.Background(), toSlogLevel(level), msg, keyvals...)
}

func toSlogLevel(level kgo.LogLevel) slog.Level {
	switch level {
	case kgo.LogLevelDebug:
		return slog.LevelDebug
	case kgo.LogLevelInfo:
		return slog.LevelInfo
	case kgo.LogLevelWarn:
		return slog.LevelWarn
	default:
		return slog.LevelError
	}
}
