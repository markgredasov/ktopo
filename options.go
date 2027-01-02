package ktopo

import (
	"log/slog"
	"os"
	"time"

	"github.com/markgredasov/ktopo/kafka"
)

type settings struct {
	cfg         Config
	logger      *slog.Logger
	consumer    kafka.Consumer
	producer    kafka.Producer
	failLevel   slog.Level
	failContent bool
	errHandler  ErrorHandler
}

func defaultSettings() settings {
	return settings{
		cfg:         DefaultConfig(),
		logger:      slog.New(slog.NewJSONHandler(os.Stderr, nil)),
		failLevel:   slog.LevelError,
		failContent: false,
	}
}

// Option - функциональная опция приложения. Опции применяются по порядку
type Option func(*settings)

// WithConfig задает конфигурацию целиком
func WithConfig(cfg Config) Option { return func(s *settings) { s.cfg = cfg } }

// WithAppID задает идентификатор приложения
func WithAppID(appID string) Option { return func(s *settings) { s.cfg.AppID = appID } }

// WithBrokers задает bootstrap-серверы
func WithBrokers(brokers ...string) Option {
	return func(s *settings) { s.cfg.Kafka.Brokers = brokers }
}

// WithStartOffset задает начальное смещение
func WithStartOffset(offset kafka.StartOffset) Option {
	return func(s *settings) { s.cfg.StartOffset = offset }
}

// WithShutdownTimeout задает временное ограничение на корректное завершение приложения
func WithShutdownTimeout(timeout time.Duration) Option {
	return func(s *settings) { s.cfg.ShutdownTimeout = timeout }
}

// WithKafkaClients задает готовые клиенты потребителей и производителей сообщений в Kafka
func WithKafkaClients(c kafka.Consumer, p kafka.Producer) Option {
	return func(s *settings) {
		s.consumer = c
		s.producer = p
	}
}

// WithLogger задает логгер (по умолчанию - JSON в stderr)
func WithLogger(log *slog.Logger) Option { return func(s *settings) { s.logger = log } }

// WithErrorHandler задает стратегию обработки сбойных сообщений. По умолчанию - FailFast.
// Ошибки сериализации/десериализации обрабатываются по той же стратегии.
func WithErrorHandler(h ErrorHandler) Option { return func(s *settings) { s.errHandler = h } }

// WithFailLevel задает уровень логирования записей о сбое обработки сообщения
func WithFailLevel(level slog.Level) Option { return func(s *settings) { s.failLevel = level } }

// WithLogFailedContent устанавливает значение failContent. Если failContent = true,
// в лог попадают ключ и значение сбойного сообщения. По умолчанию failContent = false.
func WithLogFailedContent(failContent bool) Option {
	return func(s *settings) { s.failContent = failContent }
}
