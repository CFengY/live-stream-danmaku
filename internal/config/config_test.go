package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// defaultConfigPath 指向仓库根目录随版本提交的默认配置层。
const defaultConfigPath = "../../config.default.yaml"

// writeOverlay 在临时目录写一个覆盖层文件并返回其路径。
func writeOverlay(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write overlay: %v", err)
	}
	return path
}

// clearEnv 清空环境变量，避免宿主机上的值干扰断言。
// Viper 默认把空值环境变量视为未设置，因此置空等同于清除。
func clearEnv(t *testing.T) {
	t.Helper()
	t.Setenv("JWT_SECRET", "")
	t.Setenv("DANMAKU_TOKEN", "")
}

func TestLoadDefaults(t *testing.T) {
	clearEnv(t)

	cfg, err := Load(defaultConfigPath, "", false)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	// 时长字段依赖解码钩子把 "3s" 这类字面量转成 time.Duration。
	// 若钩子未生效，这里会拿到纳秒整数或零值，因此逐个断言。
	durations := []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{"ws.broadcast_interval", cfg.WS.BroadcastInterval, 3 * time.Second},
		{"ws.online_ttl", cfg.WS.OnlineTTL, 7 * time.Second},
		{"mysql.conn_max_lifetime", cfg.MySQL.ConnMaxLifetime, time.Hour},
		{"kafka.producer.flush_frequency", cfg.Kafka.Producer.FlushFrequency, 50 * time.Millisecond},
		{"consumer.flush_interval", cfg.Consumer.FlushInterval, 2 * time.Second},
	}
	for _, d := range durations {
		if d.got != d.want {
			t.Errorf("%s = %v, want %v", d.name, d.got, d.want)
		}
	}

	if cfg.WS.WorkerCount != 100 {
		t.Errorf("ws.worker_count = %d, want 100", cfg.WS.WorkerCount)
	}
	if cfg.WS.WriteBatchMax != 64 {
		t.Errorf("ws.write_batch_max = %d, want 64", cfg.WS.WriteBatchMax)
	}
	// 发送队列缓冲刻意取小：它同时是每连接的常驻内存，调大只会把
	// "客户端跟不上"掩盖更久，不改变稳态吞吐。
	if cfg.WS.ClientSendChanSize != 512 {
		t.Errorf("ws.client_send_chan_size = %d, want 512", cfg.WS.ClientSendChanSize)
	}
	if cfg.Kafka.Topic != "danmaku_save_topic" {
		t.Errorf("kafka.topic = %q, want danmaku_save_topic", cfg.Kafka.Topic)
	}
	if len(cfg.Kafka.Brokers) != 1 || cfg.Kafka.Brokers[0] != "127.0.0.1:9092" {
		t.Errorf("kafka.brokers = %v, want [127.0.0.1:9092]", cfg.Kafka.Brokers)
	}
	if cfg.Kafka.Consumer.FetchDefault != 5242880 {
		t.Errorf("kafka.consumer.fetch_default = %d, want 5242880", cfg.Kafka.Consumer.FetchDefault)
	}
	// 用范围而不是具体值：这是每次压测都会调的旋钮，钉死它只会在调参时误报。
	// 这里要验证的是浮点能正确解码，以及取值落在合法区间内。
	if r := cfg.Benchmark.ActiveUserRatio; r <= 0 || r > 1 {
		t.Errorf("benchmark.active_user_ratio = %v, 应落在 (0, 1]", r)
	}
}

func TestDSN(t *testing.T) {
	clearEnv(t)

	cfg, err := Load(defaultConfigPath, "", false)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	// DSN 必须与改造前 db.go 里的硬编码串保持一致，否则现有数据库连不上。
	const want = "root:root@tcp(127.0.0.1:3306)/danmaku_db?charset=utf8mb4&parseTime=True&loc=Local"
	if got := cfg.MySQL.DSN(); got != want {
		t.Errorf("DSN() = %q, want %q", got, want)
	}
}

func TestOverlayOverridesDefault(t *testing.T) {
	clearEnv(t)

	overlay := writeOverlay(t, "server:\n  port: \"9090\"\nredis:\n  addr: 10.0.0.5:6379\n")
	cfg, err := Load(defaultConfigPath, overlay, false)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Server.Port != "9090" {
		t.Errorf("server.port = %q, want 9090", cfg.Server.Port)
	}
	if cfg.Redis.Addr != "10.0.0.5:6379" {
		t.Errorf("redis.addr = %q, want 10.0.0.5:6379", cfg.Redis.Addr)
	}
	// 覆盖层没提到的键必须保留默认层的值。
	if cfg.Kafka.Topic != "danmaku_save_topic" {
		t.Errorf("kafka.topic = %q, want default danmaku_save_topic", cfg.Kafka.Topic)
	}
	if cfg.WS.WorkerCount != 100 {
		t.Errorf("ws.worker_count = %d, want default 100", cfg.WS.WorkerCount)
	}
}

func TestEnvOverridesFileLayers(t *testing.T) {
	overlay := writeOverlay(t, "server:\n  jwt_secret: \"secret-from-file-padded-to-32-bytes\"\n")
	t.Setenv("JWT_SECRET", "secret-from-environment-padded-32-bytes")

	cfg, err := Load(defaultConfigPath, overlay, false)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Server.JWTSecret != "secret-from-environment-padded-32-bytes" {
		t.Errorf("server.jwt_secret = %q, want the environment value to win", cfg.Server.JWTSecret)
	}
}

func TestPrefixedEnvOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("DANMAKU_SERVER_PORT", "9999")

	cfg, err := Load(defaultConfigPath, "", false)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Server.Port != "9999" {
		t.Errorf("server.port = %q, want 9999 from DANMAKU_SERVER_PORT", cfg.Server.Port)
	}
}

func TestDanmakuTokenEnvOverridesToken(t *testing.T) {
	t.Setenv("JWT_SECRET", "")
	t.Setenv("DANMAKU_TOKEN", "token-from-environment")

	cfg, err := Load(defaultConfigPath, "", false)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Client.Token != "token-from-environment" {
		t.Errorf("client.token = %q, want token-from-environment", cfg.Client.Token)
	}
	if cfg.Benchmark.Token != "token-from-environment" {
		t.Errorf("benchmark.token = %q, want token-from-environment", cfg.Benchmark.Token)
	}
}

func TestMissingDefaultLayerFails(t *testing.T) {
	clearEnv(t)

	_, err := Load(filepath.Join(t.TempDir(), "absent.yaml"), "", false)
	if err == nil {
		t.Fatal("Load with a missing default layer should fail")
	}
	if !strings.Contains(err.Error(), "absent.yaml") {
		t.Errorf("error should name the missing file, got: %v", err)
	}
}

func TestMissingOverlayLayerIsAllowed(t *testing.T) {
	clearEnv(t)

	// 本地覆盖层是可选的，路径不存在不应报错。
	if _, err := Load(defaultConfigPath, filepath.Join(t.TempDir(), "absent.yaml"), false); err != nil {
		t.Fatalf("Load with a missing overlay should succeed, got: %v", err)
	}
	if _, err := Load(defaultConfigPath, "", false); err != nil {
		t.Fatalf("Load with an empty overlay path should succeed, got: %v", err)
	}
}

func TestRequiredOverlayMustExist(t *testing.T) {
	clearEnv(t)

	// 用户显式指定 -config 时，路径打错必须报错，而不是静默用默认值跑起来。
	missing := filepath.Join(t.TempDir(), "absent.yaml")
	_, err := Load(defaultConfigPath, missing, true)
	if err == nil {
		t.Fatal("an explicitly requested but missing overlay should fail")
	}
	if !strings.Contains(err.Error(), "absent.yaml") {
		t.Errorf("error should name the missing overlay, got: %v", err)
	}

	// 覆盖层存在时行为不变。
	overlay := writeOverlay(t, "server:\n  port: \"9090\"\n")
	cfg, err := Load(defaultConfigPath, overlay, true)
	if err != nil {
		t.Fatalf("Load with an existing required overlay: %v", err)
	}
	if cfg.Server.Port != "9090" {
		t.Errorf("server.port = %q, want 9090", cfg.Server.Port)
	}
}

func TestOnlineTTLMustExceedTwiceBroadcastInterval(t *testing.T) {
	clearEnv(t)

	// 默认 broadcast_interval 是 3s，阈值即 6s。
	overlay := writeOverlay(t, "ws:\n  online_ttl: 4s\n")
	_, err := Load(defaultConfigPath, overlay, false)
	if err == nil {
		t.Fatal("online_ttl shorter than twice broadcast_interval should be rejected")
	}
	if !strings.Contains(err.Error(), "online_ttl") {
		t.Errorf("error should name ws.online_ttl, got: %v", err)
	}

	// 恰好等于两倍也应被拒绝（要求严格大于）。
	boundary := writeOverlay(t, "ws:\n  online_ttl: 6s\n")
	if _, err := Load(defaultConfigPath, boundary, false); err == nil {
		t.Error("online_ttl equal to twice broadcast_interval should be rejected")
	}

	// 略大于两倍即可通过。
	ok := writeOverlay(t, "ws:\n  online_ttl: 7s\n")
	if _, err := Load(defaultConfigPath, ok, false); err != nil {
		t.Errorf("online_ttl above twice broadcast_interval should be accepted, got: %v", err)
	}
}

func TestOnlineTTLDerivesFromBroadcastInterval(t *testing.T) {
	clearEnv(t)

	// 默认层的 online_ttl 是 0（表示派生）。只调大 broadcast_interval 时，
	// online_ttl 应自动跟随，而不是因为撞上隐含约束导致启动失败。
	overlay := writeOverlay(t, "ws:\n  broadcast_interval: 10s\n")
	cfg, err := Load(defaultConfigPath, overlay, false)
	if err != nil {
		t.Fatalf("changing only broadcast_interval should stay valid, got: %v", err)
	}
	if want := 21 * time.Second; cfg.WS.OnlineTTL != want {
		t.Errorf("ws.online_ttl = %v, want derived %v", cfg.WS.OnlineTTL, want)
	}

	// 显式值优先于派生，并且同样受约束检查。
	explicit := writeOverlay(t, "ws:\n  broadcast_interval: 10s\n  online_ttl: 30s\n")
	cfg, err = Load(defaultConfigPath, explicit, false)
	if err != nil {
		t.Fatalf("explicit online_ttl above the bound should be accepted, got: %v", err)
	}
	if cfg.WS.OnlineTTL != 30*time.Second {
		t.Errorf("explicit ws.online_ttl = %v, want 30s", cfg.WS.OnlineTTL)
	}
}

func TestInvalidEnumRejected(t *testing.T) {
	clearEnv(t)

	cases := []struct {
		name    string
		overlay string
		key     string
	}{
		{"compression", "kafka:\n  producer:\n    compression: brotli\n", "kafka.producer.compression"},
		{"required_acks", "kafka:\n  producer:\n    required_acks: someday\n", "kafka.producer.required_acks"},
		{"offsets_initial", "kafka:\n  consumer:\n    offsets_initial: middle\n", "kafka.consumer.offsets_initial"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(defaultConfigPath, writeOverlay(t, tc.overlay), false)
			if err == nil {
				t.Fatalf("invalid %s should be rejected", tc.key)
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Errorf("error should name %s, got: %v", tc.key, err)
			}
		})
	}
}

func TestValidateReportsEveryProblemAtOnce(t *testing.T) {
	clearEnv(t)

	overlay := writeOverlay(t, "mysql:\n  host: \"\"\nredis:\n  addr: \"\"\nws:\n  worker_count: 0\n")
	_, err := Load(defaultConfigPath, overlay, false)
	if err == nil {
		t.Fatal("expected validation to fail")
	}
	// 三个独立问题应一起报出，而不是只报第一个。
	for _, key := range []string{"mysql.host", "redis.addr", "ws.worker_count"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error should mention %s, got: %v", key, err)
		}
	}
}

func TestFlushMaxMessagesMustCoverFlushMessages(t *testing.T) {
	clearEnv(t)

	overlay := writeOverlay(t, "kafka:\n  producer:\n    flush_messages: 500\n    flush_max_messages: 100\n")
	_, err := Load(defaultConfigPath, overlay, false)
	if err == nil {
		t.Fatal("flush_max_messages below flush_messages should be rejected")
	}
	if !strings.Contains(err.Error(), "flush_max_messages") {
		t.Errorf("error should name flush_max_messages, got: %v", err)
	}
}
