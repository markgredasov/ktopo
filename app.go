package ktopo

import (
	"context"
	"fmt"

	kafkafranz "github.com/markgredasov/ktopo/kafka/franz"
)

// App - приложение, готовое к запуску. Содержит топологию и настройки
type App struct {
	topo *Topology
	set  settings
}

// New проверяет топологию и в случае успеха создает приложение с заданной
// топологией и опциями.
func New(t *Topology, opts ...Option) (*App, error) {
	s := defaultSettings()
	for _, o := range opts {
		o(&s)
	}

	if err := t.Validate(); err != nil {
		return nil, err
	}

	return &App{topo: t, set: s}, nil
}

// Run запускает приложение.
// Если потребитель или производитель не задан, по умолчанию создаются kafka-клиенты
// с помощью библиотеки github.com/twmb/franz-go
func (a *App) Run(ctx context.Context) error {
	consumer := a.set.consumer
	producer := a.set.producer

	if consumer == nil || producer == nil {
		var err error
		consumer, producer, err = kafkafranz.NewClients(
			a.set.cfg.Kafka, a.set.cfg.AppID, a.set.cfg.StartOffset, a.set.logger,
		)
		if err != nil {
			return fmt.Errorf("ktopo: create kafka clients: %w", err)
		}
	}

	return newEngine(a.topo, &a.set, consumer, producer).run(ctx)
}
