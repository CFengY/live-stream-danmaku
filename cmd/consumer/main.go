package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/charlesAcmen/livestream-danmaku/internal/config"
	"github.com/charlesAcmen/livestream-danmaku/internal/consumer"
	"github.com/charlesAcmen/livestream-danmaku/internal/infra"
	"github.com/charlesAcmen/livestream-danmaku/internal/logger"
	"github.com/charlesAcmen/livestream-danmaku/internal/repo"
)

// visitedFlags 返回本次运行中被显式设置过的 flag 名集合。
func visitedFlags() map[string]bool {
	visited := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	return visited
}

// main 启动 Kafka 消费者，把弹幕批量落盘到 MySQL。
//
// 参数：无函数参数；通过 -config 指定本地覆盖层。
// 返回：无返回值；配置、数据库或 Kafka 初始化失败时记录致命日志并退出进程。
func main() {
	defaultConfig := flag.String("config-default", config.DefaultPath, "默认配置层路径")
	configPath := flag.String("config", config.OverlayPath, "本地覆盖层路径，可以不存在")
	flag.Parse()

	// 配置必须先于 logger 加载：日志格式本身是配置项。
	cfg, err := config.Load(*defaultConfig, *configPath, visitedFlags()["config"])
	if err != nil {
		fmt.Fprintf(os.Stderr, "[KAFKA CONSUMER] 配置加载失败: %v\n", err)
		os.Exit(1)
	}

	// 1. init Logger
	logger.InitLogger(cfg.Log.Env)
	defer logger.Sync()

	logger.Log.Info("[KAFKA CONSUMER]Starting Kafka Consumer...")

	// 2. init db
	db, err := infra.InitDB(cfg.MySQL)
	if err != nil {
		logger.Log.Fatal("[KAFKA CONSUMER]Database initialization failed", zap.Error(err))
	}
	logger.Log.Info("[KAFKA CONSUMER]Database initialized")

	messageRepo := repo.NewMessageRepo(db)
	handler := consumer.NewDanmakuHandler(messageRepo, cfg.Consumer)

	group, err := infra.InitKafkaConsumerGroup(cfg.Kafka)
	if err != nil {
		logger.Log.Fatal("[KAFKA CONSUMER]Consumer group initialization failed", zap.Error(err))
	}
	defer group.Close()

	// 3. Setup Graceful Shutdown
	// Create a context that can be canceled.
	ctx, cancel := context.WithCancel(context.Background())

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		logger.Log.Info("[KAFKA CONSUMER]Signal received, shutting down...", zap.String("signal", sig.String()))
		cancel() // cancel context，notify group.Consume to exit
	}()

	// 4. start consuming
	logger.Log.Info("[KAFKA CONSUMER]Ready to process messages",
		zap.String("topic", cfg.Kafka.Topic),
		zap.String("group", cfg.Kafka.GroupID),
		zap.Int("batch_size", cfg.Consumer.BatchSize),
	)

	for {
		// Consume is a blocking call.
		// It returns when:
		// A) A rebalance occurs (new member joined/left) -> Loop continues
		// B) Context is canceled -> Loop breaks
		err := group.Consume(ctx, []string{cfg.Kafka.Topic}, handler)
		if err != nil {
			logger.Log.Error("[KAFKA CONSUMER]Consume loop error", zap.Error(err))
			// retry after a bit，用 select 而不是 Sleep，让关闭信号不必等满这个间隔
			select {
			case <-ctx.Done():
			case <-time.After(cfg.Consumer.RetryDelay):
			}
		}
		if ctx.Err() != nil {
			break
		}
	}

	logger.Log.Info("[KAFKA CONSUMER]Consumer exited")
}
