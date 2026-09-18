package infra

import (
	"fmt"

	"github.com/IBM/sarama"
	"github.com/charlesAcmen/livestream-danmaku/internal/config"
	"github.com/charlesAcmen/livestream-danmaku/internal/logger"
	"go.uber.org/zap"
)

// InitKafkaProducer 创建异步生产者，按配置设置确认策略、压缩与批处理。
//
// 参数：cfg：brokers 与生产者参数；主题不在这里指定，由发送方携带。
// 返回：sarama.AsyncProducer：可用的异步生产者；error：初始化失败时的错误。
func InitKafkaProducer(cfg config.KafkaConfig) (sarama.AsyncProducer, error) {
	p := cfg.Producer
	saramaCfg := sarama.NewConfig()

	// Allow more buffering in memory.
	saramaCfg.ChannelBufferSize = p.ChannelBufferSize

	// We must wait for the acknowledgment from Kafka to ensure data is safe:
	// NoResponse / WaitForLocal (leader returns OK after receiving) /
	// WaitForAll (all followers synced).
	// For Danmaku, speed > absolute consistency.
	saramaCfg.Producer.RequiredAcks = requiredAcks(p.RequiredAcks)

	// Snappy is the standard for Kafka logging (fast, low CPU).
	// This drastically reduces network bandwidth usage.
	saramaCfg.Producer.Compression = compression(p.Compression)

	// Improve batching: sarama waits until the message count, byte size or time
	// threshold is reached, so we do not send a flood of tiny packets.
	// (Producer.Flush.MaxMessages must be >= Producer.Flush.Messages when set)
	saramaCfg.Producer.Flush.Messages = p.FlushMessages
	saramaCfg.Producer.Flush.MaxMessages = p.FlushMaxMessages
	saramaCfg.Producer.Flush.Frequency = p.FlushFrequency
	saramaCfg.Producer.Flush.Bytes = p.FlushBytes

	// performance optimization: no return for successful msgs (reduce channel overhead)
	saramaCfg.Producer.Return.Successes = false
	// return msgs with error, otherwise have no ability to monitor KAFKA
	saramaCfg.Producer.Return.Errors = true
	// multiple partitions in one topic of Kafka:
	// use Random partitioner to distribute messages evenly in all partitions
	saramaCfg.Producer.Partitioner = sarama.NewRandomPartitioner

	producer, err := sarama.NewAsyncProducer(cfg.Brokers, saramaCfg)
	if err != nil {
		return nil, fmt.Errorf("start kafka async producer: %w", err)
	}
	// Drain the producer error channel: leaving it unread would eventually
	// fill up and block the producer.
	go func() {
		for e := range producer.Errors() {
			logger.Log.Error("[KAFKA INFRA] Kafka Async Write Error",
				zap.Error(e.Err),
				zap.Any("msg", e.Msg),
			)
		}
	}()
	return producer, nil
}

// InitKafkaConsumerGroup 创建消费者组，按配置设置起始偏移与拉取批量。
//
// 参数：cfg：brokers、消费组 ID 与消费者参数。
// 返回：sarama.ConsumerGroup：可用的消费者组；error：初始化失败时的错误。
func InitKafkaConsumerGroup(cfg config.KafkaConfig) (sarama.ConsumerGroup, error) {
	saramaCfg := sarama.NewConfig()

	// OffsetOldest: if the group is new, start from the very beginning, so we do
	// not miss messages sent while the consumer was down.
	// OffsetNewest: discard history.
	if cfg.Consumer.OffsetsInitial == "newest" {
		saramaCfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	} else {
		saramaCfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	}

	// Performance: fetch a large chunk to feed our batch handler and reduce
	// network round-trips (sarama's default is 1MB).
	saramaCfg.Consumer.Fetch.Default = cfg.Consumer.FetchDefault
	// Limit error logging for debugging
	saramaCfg.Consumer.Return.Errors = true

	group, err := sarama.NewConsumerGroup(cfg.Brokers, cfg.GroupID, saramaCfg)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer group: %w", err)
	}

	// Monitor errors in background. Handling them here is safer than leaving the
	// channel full, which would block the consumer.
	go func() {
		for e := range group.Errors() {
			logger.Log.Error("[KAFKA INFRA] Consumer Group Error", zap.Error(e))
		}
	}()

	return group, nil
}

// requiredAcks 把配置中的确认策略映射为 sarama 常量。
// 取值合法性由 config.Validate 保证，因此 default 落到 local。
func requiredAcks(value string) sarama.RequiredAcks {
	switch value {
	case "none":
		return sarama.NoResponse
	case "all":
		return sarama.WaitForAll
	default:
		return sarama.WaitForLocal
	}
}

// compression 把配置中的压缩算法映射为 sarama 常量。
// 取值合法性由 config.Validate 保证，因此 default 落到 snappy。
func compression(value string) sarama.CompressionCodec {
	switch value {
	case "none":
		return sarama.CompressionNone
	case "gzip":
		return sarama.CompressionGZIP
	case "lz4":
		return sarama.CompressionLZ4
	case "zstd":
		return sarama.CompressionZSTD
	default:
		return sarama.CompressionSnappy
	}
}

// PushToInput 把一条已序列化的消息投递给异步生产者。
//
// 参数：producer：已初始化的异步生产者；topic：目标主题；payload：已序列化的消息体。
// 返回：无；生产者内部缓冲写满时会阻塞，形成对上游的背压。
func PushToInput(producer sarama.AsyncProducer, topic string, payload []byte) {
	// Produce to Kafka (For Storage/Persistence)
	// 'payload' is already a JSON bytes containing user info & content.
	msg := &sarama.ProducerMessage{
		Topic: topic,
		// Kafka is a byte logging system that deal with binary bytes stream
		Value: sarama.ByteEncoder(payload),
	}
	producer.Input() <- msg
	// select {
	// // Async send (Non-blocking)
	// case producer.Input() <- msg:
	// default:
	// 	// [CIRCUIT BREAKER]
	// 	// If Sarama's internal buffer (Channel) is full, we DROP the message.
	// 	// This prevents the Manager from hanging and ensures real-time broadcast (Redis)
	// 	// remains unaffected even if Kafka is slow or down.
	// 	logger.Log.Warn("[KAFKA INFRA] Kafka input buffer full, dropping persistence message")
	// }
}
