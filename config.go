package ktopo

import (
	"fmt"
	"time"

	"github.com/markgredasov/ktopo/internal/kafka"
)

// Config - полная конфигурация приложения
type Config struct {
	AppID           string
	Kafka           kafka.Config
	StartOffset     kafka.StartOffset
	ShutdownTimeout time.Duration
	MaxPollRecords  int
}

// DefaultConfig возвращает безопасные значения по умолчанию
func DefaultConfig() Config {
	return Config{
		StartOffset:     kafka.Earliest,
		ShutdownTimeout: 10 * time.Second,
	}
}

// LoadConfig загружает конфигурацию из YAML-файла
func LoadConfig(path string) (Config, error) {
	return Config{}, fmt.Errorf("ktopo: LoadConfig is not implemented yet")
}
