package kafkafranz

import "log/slog"

type slogAdapter struct {
	log *slog.Logger
}
