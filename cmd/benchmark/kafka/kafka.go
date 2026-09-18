package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
	"github.com/charlesAcmen/livestream-danmaku/internal/config"
	"github.com/charlesAcmen/livestream-danmaku/internal/infra"
	"github.com/charlesAcmen/livestream-danmaku/internal/logger"
	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"go.uber.org/zap"
)

// visitedFlags 返回本次运行中被显式设置过的 flag 名集合。
func visitedFlags() map[string]bool {
	visited := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	return visited
}

func sendDanmaku(producer sarama.AsyncProducer, topic string, payload []byte) {
	producer.Input() <- &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(payload),
	}
}

// main 以纯写入方式压测 Kafka 的生产吞吐，不经过 WebSocket 链路。
//
// 参数：无函数参数；-config 指定本地覆盖层。broker 与主题取自 kafka 段，
// 消息数与并发度取自 benchmark.kafka 段。
// 返回：无返回值；配置或生产者初始化失败时记录致命日志并退出进程。
func main() {
	defaultConfig := flag.String("config-default", config.DefaultPath, "默认配置层路径")
	configPath := flag.String("config", config.OverlayPath, "本地覆盖层路径，可以不存在")
	flag.Parse()

	cfg, err := config.Load(*defaultConfig, *configPath, visitedFlags()["config"])
	if err != nil {
		fmt.Fprintf(os.Stderr, "[BENCHMARK] 配置加载失败: %v\n", err)
		os.Exit(1)
	}
	bench := cfg.Benchmark.Kafka

	// 1. Init Logger
	logger.InitLogger(cfg.Log.Env)
	defer logger.Sync()

	// 2. Init Producer
	logger.Log.Info("[BENCHMARK] Initializing Producer...")
	producer, err := infra.InitKafkaProducer(cfg.Kafka)
	if err != nil {
		logger.Log.Fatal("[BENCHMARK] Failed to start producer", zap.Error(err))
	}

	// Critical: Close producer on exit to flush remaining buffered messages
	defer func() {
		if err := producer.Close(); err != nil {
			logger.Log.Error("[BENCHMARK]Failed to close producer", zap.Error(err))
		}
	}()

	// 3. Prepare Data
	// Construct a standard packet
	danmaku := model.DanmakuMessage{
		// ID is handled by AutoIncrement in DB, usually 0 here
		RoomID:   bench.RoomID,
		UserID:   12345, // Mock User ID
		Content:  "This is a stress test message for Kafka optimization",
		SendTime: time.Now(),
	}

	contentBytes, err := json.Marshal(danmaku)
	if err != nil {
		logger.Log.Fatal("[BENCHMARK] Failed to marshal danmaku", zap.Error(err))
	}

	packet := model.WsPacket{
		Type:   model.TypeDanmaku,
		RoomID: bench.RoomID,
		Data:   contentBytes,
	}
	payload, err := json.Marshal(packet)
	if err != nil {
		logger.Log.Fatal("[BENCHMARK] Failed to marshal packet", zap.Error(err))
	}

	// 4. Start Benchmark
	logger.Log.Info("[BENCHMARK] Starting...",
		zap.Int("total", bench.TotalMessages),
		zap.Int("concurrency", bench.Goroutines))

	var sentCount int64
	wg := sync.WaitGroup{}
	startTime := time.Now()

	msgsPerWorker := bench.TotalMessages / bench.Goroutines

	for i := 0; i < bench.Goroutines; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < msgsPerWorker; j++ {
				sendDanmaku(producer, cfg.Kafka.Topic, payload)
				atomic.AddInt64(&sentCount, 1)
				time.Sleep(1 * time.Millisecond)
			}
		}(i)
	}

	wg.Wait()
	duration := time.Since(startTime)

	// 5. Report Results
	logger.Log.Info("[BENCHMARK] Finished",
		zap.Int64("sent", sentCount),
		zap.Duration("duration", duration),
		zap.Float64("throughput_qps", float64(bench.TotalMessages)/duration.Seconds()),
	)

	// Give some time for Async Producer to flush remaining background tasks/errors
	logger.Log.Info("[BENCHMARK] Waiting 3 seconds for background flushes...")
	time.Sleep(3 * time.Second)
}
