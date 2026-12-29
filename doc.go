// Package ktopo - декларативный фреймворк потоковой обработки сообщений Apache Kafka.
//
// Конвейер описывается как топология: источники (From), цепочки операторов
// (Map, Filter, FlatMap, Branch, Merge, Count, Reduce и другие) и приемники (To).
// Типы ключей и значений проверяются компилятором за счет обобщенных типов.
//
//	t := ktopo.NewTopology()
//	ktopo.From(t, serde.String(), serde.String(), "in").
//		Filter(func(_, v string) bool { return v != "" }).
//		To("out", serde.String(), serde.String())
//
//	app, err := ktopo.New(t, ktopo.WithAppID("my-app"), ktopo.WithBrokers("localhost:9092"))
//	if err != nil {
//		return err
//	}
//	return app.Run(ctx)
//
// Смещения фиксируются только после записи результатов в выходные топики,
// поэтому гарантируется доставка не ниже at-least-once.
package ktopo
