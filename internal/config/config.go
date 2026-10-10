// Package config 加载并校验服务的 YAML 配置。
//
// 配置按三层叠加，优先级由低到高：
//
//	config.default.yaml  随仓库提交的默认层，所有键都有值，必须存在
//	config.yaml          本地覆盖层，被 .gitignore 忽略，可以不存在
//	环境变量             最高优先级
//
// 环境变量有两条通道：显式绑定的 JWT_SECRET / DANMAKU_TOKEN 保持原有名字不变，
// 其余键可通过 DANMAKU_ 前缀加下划线路径覆盖，例如 server.port 对应
// DANMAKU_SERVER_PORT。
package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"time"

	"github.com/spf13/viper"
)

// DefaultPath 是随仓库提交的默认配置层，必须存在。
const DefaultPath = "config.default.yaml"

// OverlayPath 是本地覆盖层的默认路径，可以不存在。
const OverlayPath = "config.yaml"

// envPrefix 用于非显式绑定键的环境变量前缀。
const envPrefix = "DANMAKU"

// Config 是服务的完整配置，按用途分段。
type Config struct {
	Log       LogConfig       `mapstructure:"log"`
	Server    ServerConfig    `mapstructure:"server"`
	MySQL     MySQLConfig     `mapstructure:"mysql"`
	Redis     RedisConfig     `mapstructure:"redis"`
	Kafka     KafkaConfig     `mapstructure:"kafka"`
	Consumer  ConsumerConfig  `mapstructure:"consumer"`
	WS        WSConfig        `mapstructure:"ws"`
	Client    ClientConfig    `mapstructure:"client"`
	Benchmark BenchmarkConfig `mapstructure:"benchmark"`
}

// LogConfig 控制日志输出格式。
type LogConfig struct {
	// Env 为 "prod" 时输出 JSON，其余值输出带颜色的开发格式。
	Env string `mapstructure:"env"`
}

// ServerConfig 是弹幕 HTTP 与 WebSocket 服务的配置。
//
// JWT 有效期（auth.TokenTTL）保持为代码常量：它属于安全策略而非部署参数，
// 且暴露成配置需要改动 auth.NewTokens 的签名。
type ServerConfig struct {
	Port string `mapstructure:"port"`
	// JWTSecret 是 HS256 签名密钥。留空时必须由环境变量 JWT_SECRET 提供，
	// 长度下限由 auth.NewTokens 统一校验。
	JWTSecret string `mapstructure:"jwt_secret"`
	// SkipUserLookup 跳过受保护接口的用户存在性查询，直接把 token 里的
	// 用户视为合法。只用于压测：每个 WebSocket 握手都会查一次用户表，
	// 几千条并发连接会把 MySQL 打满、握手超时。
	// 打开它等于放弃「用户已被删除」这层校验，生产环境必须保持 false。
	SkipUserLookup bool `mapstructure:"skip_user_lookup"`
}

// MySQLConfig 描述 MySQL 连接与连接池参数。
type MySQLConfig struct {
	Host     string `mapstructure:"host"`
	Port     int    `mapstructure:"port"`
	User     string `mapstructure:"user"`
	Password string `mapstructure:"password"`
	Database string `mapstructure:"database"`
	Charset  string `mapstructure:"charset"`

	MaxOpenConns    int           `mapstructure:"max_open_conns"`
	MaxIdleConns    int           `mapstructure:"max_idle_conns"`
	ConnMaxLifetime time.Duration `mapstructure:"conn_max_lifetime"`
}

// DSN 拼装 go-sql-driver/mysql 使用的连接串。
func (c MySQLConfig) DSN() string {
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=%s&parseTime=True&loc=Local",
		c.User, c.Password, c.Host, c.Port, c.Database, c.Charset)
}

// RedisConfig 描述 Redis 连接参数。
//
// 单条命令的上下文超时（infra.RedisCancelTimeout）与黑名单超时
// （auth.blacklistTimeout）保持为代码常量：它们不随部署环境变化，
// 且暴露成配置需要引入可变包级全局或改动构造函数签名。
type RedisConfig struct {
	Addr     string `mapstructure:"addr"`
	Password string `mapstructure:"password"`
	DB       int    `mapstructure:"db"`
	PoolSize int    `mapstructure:"pool_size"`
}

// KafkaConfig 描述 Kafka 连接、主题与收发两端参数。
type KafkaConfig struct {
	Brokers []string `mapstructure:"brokers"`
	// Topic 是弹幕持久化主题，生产者与消费者共用这一个来源。
	Topic    string              `mapstructure:"topic"`
	GroupID  string              `mapstructure:"group_id"`
	Producer KafkaProducerConfig `mapstructure:"producer"`
	Consumer KafkaConsumerConfig `mapstructure:"consumer"`
}

// KafkaProducerConfig 是异步生产者的批处理与压缩参数。
type KafkaProducerConfig struct {
	ChannelBufferSize int           `mapstructure:"channel_buffer_size"`
	RequiredAcks      string        `mapstructure:"required_acks"` // none | local | all
	Compression       string        `mapstructure:"compression"`   // none | gzip | snappy | lz4 | zstd
	FlushMessages     int           `mapstructure:"flush_messages"`
	FlushMaxMessages  int           `mapstructure:"flush_max_messages"`
	FlushFrequency    time.Duration `mapstructure:"flush_frequency"`
	FlushBytes        int           `mapstructure:"flush_bytes"`
}

// KafkaConsumerConfig 是消费者组的拉取参数。
type KafkaConsumerConfig struct {
	OffsetsInitial string `mapstructure:"offsets_initial"` // oldest | newest
	FetchDefault   int32  `mapstructure:"fetch_default"`
}

// ConsumerConfig 是落盘服务的批处理与重试参数。
type ConsumerConfig struct {
	BatchSize     int           `mapstructure:"batch_size"`
	FlushInterval time.Duration `mapstructure:"flush_interval"`
	MaxDBRetries  int           `mapstructure:"max_db_retries"`
	Backoff       time.Duration `mapstructure:"backoff"`
	ChannelBuffer int           `mapstructure:"channel_buffer"`
	RetryDelay    time.Duration `mapstructure:"retry_delay"`
}

// WSConfig 是 WebSocket 广播与连接管理参数。
type WSConfig struct {
	WorkerCount        int           `mapstructure:"worker_count"`
	BroadcastInterval  time.Duration `mapstructure:"broadcast_interval"`
	OnlineTTL          time.Duration `mapstructure:"online_ttl"`
	BroadcastChanSize  int           `mapstructure:"broadcast_chan_size"`
	JobChanSize        int           `mapstructure:"job_chan_size"`
	ClientPoolCap      int           `mapstructure:"client_pool_cap"`
	ClientSendChanSize int           `mapstructure:"client_send_chan_size"`
	// WriteBatchMax 是单个客户端一次写最多合并的弹幕条数。
	// 一条一次写的话，系统调用数会随连接数线性放大。
	WriteBatchMax int `mapstructure:"write_batch_max"`
	// PublishBatchMax 是发布到 Redis 时一次网络往返最多合并的弹幕条数。
	// 逐条发布时每条都要一次往返，而弹幕很小，往返开销远大于消息本身。
	PublishBatchMax   int           `mapstructure:"publish_batch_max"`
	SubReadyTimeout   time.Duration `mapstructure:"sub_ready_timeout"`
	ReconcileInterval time.Duration `mapstructure:"reconcile_interval"`
}

// ClientConfig 是交互式 CLI 客户端的默认值。
type ClientConfig struct {
	// Host 是服务端主机名。默认为本机；在容器里 127.0.0.1 指向容器自身，
	// 需要改成服务名（例如 compose 里的 server）。
	Host string `mapstructure:"host"`
	Port string `mapstructure:"port"`
	Room string `mapstructure:"room"`
	// Token 默认取自环境变量 DANMAKU_TOKEN，也可被 -token 覆盖。
	Token string `mapstructure:"token"`
}

// BenchmarkConfig 是压测工具的默认值。
type BenchmarkConfig struct {
	Hosts           []string      `mapstructure:"hosts"`
	TotalClients    int           `mapstructure:"total_clients"`
	ActiveUserRatio float64       `mapstructure:"active_user_ratio"`
	MessageInterval time.Duration `mapstructure:"message_interval"`
	RoomCapacity    int           `mapstructure:"room_capacity"`
	RampUpSpeed     time.Duration `mapstructure:"ramp_up_speed"`
	ReportInterval  time.Duration `mapstructure:"report_interval"`
	RoomPrefix      string        `mapstructure:"room_prefix"`
	// Token 默认取自环境变量 DANMAKU_TOKEN，也可被 -token 覆盖。
	Token string             `mapstructure:"token"`
	Kafka BenchmarkKafkaConf `mapstructure:"kafka"`
}

// BenchmarkKafkaConf 是 Kafka 纯写入压测的参数。
type BenchmarkKafkaConf struct {
	TotalMessages int    `mapstructure:"total_messages"`
	Goroutines    int    `mapstructure:"goroutines"`
	RoomID        string `mapstructure:"room_id"`
}

// Load 读取默认层与覆盖层，叠加环境变量后解码并校验。
//
// 参数：defaultPath 是必须存在的默认配置路径；overlayPath 是覆盖层路径，
// 传空字符串表示不使用覆盖层；requireOverlay 为 true 时覆盖层必须存在。
// 返回：*Config：校验通过的配置；error：读取、解码或校验失败时的错误。
//
// requireOverlay 用于区分两种情况：覆盖层是程序默认去找的（可以不存在），
// 还是使用者用 -config 显式指定的（打错路径必须报错，而不是静默用默认值跑起来）。
func Load(defaultPath, overlayPath string, requireOverlay bool) (*Config, error) {
	v := viper.New()
	v.SetConfigType("yaml")

	if err := readLayer(v, defaultPath, true, true); err != nil {
		return nil, err
	}
	if err := readLayer(v, overlayPath, requireOverlay, false); err != nil {
		return nil, err
	}
	bindEnv(v)

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	cfg.normalize()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// normalize 填补派生字段，必须在 Validate 之前调用。
//
// ws.online_ttl 留 0 时按 2×broadcast_interval + 1s 派生。两个值之间存在隐含约束，
// 若各自都写死独立默认值，使用者只调大 broadcast_interval 就会撞上校验失败，
// 被迫去理解一个并不显眼的关系；派生则让「只改一个键」永远安全。
// 显式写了非零值时以显式值为准，并交由 Validate 检查是否满足约束。
func (c *Config) normalize() {
	if c.WS.OnlineTTL == 0 && c.WS.BroadcastInterval > 0 {
		c.WS.OnlineTTL = 2*c.WS.BroadcastInterval + time.Second
	}
}

// readLayer 读取一层配置文件。
//
// mustExist 控制文件缺失是否算错误；first 控制这一层是建立初始状态
// （viper.ReadConfig，会替换内部状态）还是叠加到已有值之上（viper.MergeConfig）。
// 这两个属性互相独立：漏掉必填的覆盖层要报错，但它依然只能叠加、不能替换默认层。
func readLayer(v *viper.Viper, path string, mustExist, first bool) error {
	if path == "" {
		if mustExist {
			return errors.New("config file path must not be empty")
		}
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		if !mustExist && errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open config %q: %w", path, err)
	}
	defer f.Close()

	if first {
		if err := v.ReadConfig(f); err != nil {
			return fmt.Errorf("read config %q: %w", path, err)
		}
		return nil
	}
	if err := v.MergeConfig(f); err != nil {
		return fmt.Errorf("merge config %q: %w", path, err)
	}
	return nil
}

// bindEnv 绑定环境变量。
//
// JWT_SECRET 与 DANMAKU_TOKEN 显式绑定，以保持 README 已公开的变量名不变，
// 而不是被前缀规则派生成 DANMAKU_SERVER_JWT_SECRET。其余键走 AUTOMATIC 前缀
// 通道，例如 server.port 对应 DANMAKU_SERVER_PORT。
func bindEnv(v *viper.Viper) {
	v.SetEnvPrefix(envPrefix)
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	// 显式绑定优先于前缀通道。
	_ = v.BindEnv("server.jwt_secret", "JWT_SECRET")
	_ = v.BindEnv("client.token", "DANMAKU_TOKEN")
	_ = v.BindEnv("benchmark.token", "DANMAKU_TOKEN")
}
