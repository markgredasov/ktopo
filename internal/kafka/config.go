package kafka

// StartOffset - параметр, отвечающий за то, с какого смещения начинать читать сообщения
type StartOffset string

const (
	// Earliest - начать чтение с начала партиции
	Earliest StartOffset = "earliest"
	// Latest - начать чтение с последнего сообщения
	Latest StartOffset = "latest"
)

// Config - параметры подключения к кластеру Kafka
type Config struct {
	Brokers []string
}
