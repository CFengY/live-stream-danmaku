package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// 枚举字段的合法取值。internal/infra 负责把它们映射到 sarama 常量。
var (
	RequiredAcksValues   = []string{"none", "local", "all"}
	CompressionValues    = []string{"none", "gzip", "snappy", "lz4", "zstd"}
	OffsetsInitialValues = []string{"oldest", "newest"}
)

// Validate 校验配置的完整性、取值范围与跨字段约束。
//
// 参数：接收者 c 是待校验的配置。
// 返回：error：所有问题合并后的错误，配置合法时为 nil。
//
// 校验覆盖全部配置段（包括当前程序用不到的那些），因为配置文件是单一来源，
// 让拼写错误在启动时立刻暴露比在运行期静默回退更安全。
func (c *Config) Validate() error {
	var problems []error

	problems = append(problems, c.Server.validate()...)
	problems = append(problems, c.MySQL.validate()...)
	problems = append(problems, c.Redis.validate()...)
	problems = append(problems, c.Kafka.validate()...)
	problems = append(problems, c.Consumer.validate()...)
	problems = append(problems, c.WS.validate()...)
	problems = append(problems, c.Client.validate()...)
	problems = append(problems, c.Benchmark.validate()...)

	return errors.Join(problems...)
}

func (c ServerConfig) validate() []error {
	return requireNonEmpty("server.port", c.Port)
}

func (c MySQLConfig) validate() []error {
	var problems []error
	problems = append(problems, requireNonEmpty("mysql.host", c.Host)...)
	problems = append(problems, requireNonEmpty("mysql.database", c.Database)...)
	problems = append(problems, requireNonEmpty("mysql.charset", c.Charset)...)
	if c.Port < 1 || c.Port > 65535 {
		problems = append(problems, fmt.Errorf("mysql.port must be within 1-65535, got %d", c.Port))
	}
	if c.MaxOpenConns < 0 {
		problems = append(problems, fmt.Errorf("mysql.max_open_conns must not be negative, got %d", c.MaxOpenConns))
	}
	if c.MaxIdleConns < 0 {
		problems = append(problems, fmt.Errorf("mysql.max_idle_conns must not be negative, got %d", c.MaxIdleConns))
	}
	// 空闲连接数超过最大连接数时 database/sql 会静默收敛，这里提前报错避免误解。
	if c.MaxOpenConns > 0 && c.MaxIdleConns > c.MaxOpenConns {
		problems = append(problems, fmt.Errorf(
			"mysql.max_idle_conns (%d) must not exceed mysql.max_open_conns (%d)",
			c.MaxIdleConns, c.MaxOpenConns))
	}
	return problems
}

func (c RedisConfig) validate() []error {
	var problems []error
	problems = append(problems, requireNonEmpty("redis.addr", c.Addr)...)
	if c.DB < 0 {
		problems = append(problems, fmt.Errorf("redis.db must not be negative, got %d", c.DB))
	}
	if c.PoolSize < 0 {
		problems = append(problems, fmt.Errorf("redis.pool_size must not be negative, got %d", c.PoolSize))
	}
	return problems
}

func (c KafkaConfig) validate() []error {
	var problems []error
	if len(c.Brokers) == 0 {
		problems = append(problems, errors.New("kafka.brokers must not be empty"))
	}
	for i, broker := range c.Brokers {
		if strings.TrimSpace(broker) == "" {
			problems = append(problems, fmt.Errorf("kafka.brokers[%d] must not be blank", i))
		}
	}
	problems = append(problems, requireNonEmpty("kafka.topic", c.Topic)...)
	problems = append(problems, requireNonEmpty("kafka.group_id", c.GroupID)...)

	if !slices.Contains(RequiredAcksValues, c.Producer.RequiredAcks) {
		problems = append(problems, enumError("kafka.producer.required_acks", c.Producer.RequiredAcks, RequiredAcksValues))
	}
	if !slices.Contains(CompressionValues, c.Producer.Compression) {
		problems = append(problems, enumError("kafka.producer.compression", c.Producer.Compression, CompressionValues))
	}
	if c.Producer.ChannelBufferSize < 0 {
		problems = append(problems, fmt.Errorf("kafka.producer.channel_buffer_size must not be negative, got %d", c.Producer.ChannelBufferSize))
	}
	if c.Producer.FlushMessages < 0 || c.Producer.FlushMaxMessages < 0 || c.Producer.FlushBytes < 0 {
		problems = append(problems, errors.New("kafka.producer flush sizes must not be negative"))
	}
	// sarama 要求 MaxMessages >= Messages，否则批量阈值永远无法满足。
	if c.Producer.FlushMessages > 0 && c.Producer.FlushMaxMessages > 0 &&
		c.Producer.FlushMaxMessages < c.Producer.FlushMessages {
		problems = append(problems, fmt.Errorf(
			"kafka.producer.flush_max_messages (%d) must be >= flush_messages (%d)",
			c.Producer.FlushMaxMessages, c.Producer.FlushMessages))
	}
	if c.Producer.FlushFrequency < 0 {
		problems = append(problems, errors.New("kafka.producer.flush_frequency must not be negative"))
	}

	if !slices.Contains(OffsetsInitialValues, c.Consumer.OffsetsInitial) {
		problems = append(problems, enumError("kafka.consumer.offsets_initial", c.Consumer.OffsetsInitial, OffsetsInitialValues))
	}
	problems = append(problems, positive("kafka.consumer.fetch_default", c.Consumer.FetchDefault)...)
	return problems
}

func (c ConsumerConfig) validate() []error {
	var problems []error
	problems = append(problems, positive("consumer.batch_size", c.BatchSize)...)
	problems = append(problems, positive("consumer.flush_interval", c.FlushInterval)...)
	problems = append(problems, positive("consumer.channel_buffer", c.ChannelBuffer)...)
	problems = append(problems, positive("consumer.retry_delay", c.RetryDelay)...)
	if c.MaxDBRetries < 0 {
		problems = append(problems, fmt.Errorf("consumer.max_db_retries must not be negative, got %d", c.MaxDBRetries))
	}
	if c.Backoff < 0 {
		problems = append(problems, errors.New("consumer.backoff must not be negative"))
	}
	return problems
}

func (c WSConfig) validate() []error {
	var problems []error
	problems = append(problems, positive("ws.worker_count", c.WorkerCount)...)
	problems = append(problems, positive("ws.broadcast_interval", c.BroadcastInterval)...)
	problems = append(problems, positive("ws.broadcast_chan_size", c.BroadcastChanSize)...)
	problems = append(problems, positive("ws.job_chan_size", c.JobChanSize)...)
	problems = append(problems, positive("ws.client_send_chan_size", c.ClientSendChanSize)...)
	problems = append(problems, positive("ws.write_batch_max", c.WriteBatchMax)...)
	problems = append(problems, positive("ws.publish_batch_max", c.PublishBatchMax)...)
	problems = append(problems, positive("ws.sub_ready_timeout", c.SubReadyTimeout)...)
	problems = append(problems, positive("ws.reconcile_interval", c.ReconcileInterval)...)
	if c.ClientPoolCap < 0 {
		problems = append(problems, fmt.Errorf("ws.client_pool_cap must not be negative, got %d", c.ClientPoolCap))
	}
	// 在线心跳 TTL 必须显著长于上报间隔：各实例每 broadcast_interval 上报一次，
	// TTL 若不超过 2 倍间隔，单次上报延迟或抖动就会让 key 提前过期，
	// 全局在线数随之抖动。
	if c.BroadcastInterval > 0 && c.OnlineTTL <= 2*c.BroadcastInterval {
		problems = append(problems, fmt.Errorf(
			"ws.online_ttl (%s) must exceed twice ws.broadcast_interval (%s)",
			c.OnlineTTL, c.BroadcastInterval))
	}
	return problems
}

func (c ClientConfig) validate() []error {
	var problems []error
	problems = append(problems, requireNonEmpty("client.host", c.Host)...)
	problems = append(problems, requireNonEmpty("client.port", c.Port)...)
	return problems
}

func (c BenchmarkConfig) validate() []error {
	var problems []error
	if len(c.Hosts) == 0 {
		problems = append(problems, errors.New("benchmark.hosts must not be empty"))
	}
	problems = append(problems, positive("benchmark.total_clients", c.TotalClients)...)
	problems = append(problems, positive("benchmark.message_interval", c.MessageInterval)...)
	problems = append(problems, positive("benchmark.room_capacity", c.RoomCapacity)...)
	problems = append(problems, positive("benchmark.ramp_up_speed", c.RampUpSpeed)...)
	problems = append(problems, positive("benchmark.report_interval", c.ReportInterval)...)
	problems = append(problems, requireNonEmpty("benchmark.room_prefix", c.RoomPrefix)...)
	if c.ActiveUserRatio < 0 || c.ActiveUserRatio > 1 {
		problems = append(problems, fmt.Errorf("benchmark.active_user_ratio must be within 0-1, got %v", c.ActiveUserRatio))
	}
	problems = append(problems, positive("benchmark.kafka.total_messages", c.Kafka.TotalMessages)...)
	problems = append(problems, positive("benchmark.kafka.goroutines", c.Kafka.Goroutines)...)
	problems = append(problems, requireNonEmpty("benchmark.kafka.room_id", c.Kafka.RoomID)...)
	return problems
}

// requireNonEmpty 检查字符串字段非空白。
func requireNonEmpty(key, value string) []error {
	if strings.TrimSpace(value) == "" {
		return []error{fmt.Errorf("%s must not be empty", key)}
	}
	return nil
}

// positive 检查数值字段为正。
func positive[T int | int32 | float64 | time.Duration](key string, value T) []error {
	if value <= 0 {
		return []error{fmt.Errorf("%s must be positive, got %v", key, value)}
	}
	return nil
}

// enumError 生成枚举字段的取值错误，列出全部合法值。
func enumError(key, value string, allowed []string) error {
	return fmt.Errorf("%s must be one of %s, got %q", key, strings.Join(allowed, "|"), value)
}
