package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/CFengY/livestream-danmaku/internal/api"
	"github.com/CFengY/livestream-danmaku/internal/auth"
	"github.com/CFengY/livestream-danmaku/internal/config"
	"github.com/CFengY/livestream-danmaku/internal/infra"
	"github.com/CFengY/livestream-danmaku/internal/logger"
	"github.com/CFengY/livestream-danmaku/internal/repo"
	"github.com/CFengY/livestream-danmaku/internal/service"
	"github.com/CFengY/livestream-danmaku/internal/ws"
	"github.com/gin-gonic/gin" // Gin is a web framework for Go.
	"go.uber.org/zap"
)

// visitedFlags 返回本次运行中被显式设置过的 flag 名集合。
//
// 只有显式设置过的 flag 才应覆盖配置文件：否则 flag 的默认值会盖掉配置里的值。
func visitedFlags() map[string]bool {
	visited := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	return visited
}

// main 启动弹幕服务，加载配置、初始化依赖并注册认证和 WebSocket 路由。
//
// 参数：无函数参数；通过 -config 指定本地覆盖层，-port 覆盖监听端口，
// 环境变量 JWT_SECRET 优先于配置文件里的 server.jwt_secret。
// 返回：无返回值；配置或启动失败时记录致命日志并退出进程。
func main() {
	defaultConfig := flag.String("config-default", config.DefaultPath, "默认配置层路径")
	configPath := flag.String("config", config.OverlayPath, "本地覆盖层路径，可以不存在")
	port := flag.String("port", "", "监听端口，覆盖配置文件里的 server.port")
	flag.Parse()

	// 配置必须先于 logger 加载：日志格式本身是配置项。此时 logger 尚未初始化，
	// 失败信息只能直接写 stderr。
	visited := visitedFlags()
	cfg, err := config.Load(*defaultConfig, *configPath, visited["config"])
	if err != nil {
		fmt.Fprintf(os.Stderr, "[SERVER] 配置加载失败: %v\n", err)
		os.Exit(1)
	}
	if visited["port"] {
		cfg.Server.Port = *port
	}

	// 1. Initialize Logger
	// "prod" outputs JSON, anything else outputs colored development format.
	logger.InitLogger(cfg.Log.Env)
	defer logger.Sync()
	logger.Log.Info("[SERVER]Starting server...", zap.String("port", cfg.Server.Port))

	tokens, err := auth.NewTokens(cfg.Server.JWTSecret)
	if err != nil {
		logger.Log.Fatal("[SERVER] Invalid JWT configuration", zap.Error(err))
	}

	//IMPORTANT:
	//initialize Global WebSocket Handlers
	//logic handler functions[Danmaku,Like,Broadcast stats]
	ws.RegisterActionHandlers()

	// 2. Init DB (Shared by all layers)
	db, err := infra.InitDB(cfg.MySQL)
	if err != nil {
		logger.Log.Fatal("[SERVER] Database initialization failed", zap.Error(err))
	}

	// 3. Init Layers (Dependency Injection)
	// Repo -> Service -> Handler
	messageRepo := repo.NewMessageRepo(db)
	chatService := service.NewChatService(messageRepo)

	// 4. Init shared connections here, then hand them to the WebSocket Manager.
	// The Manager no longer builds its own connections, so every endpoint in use
	// comes from this one config load.
	rdb := infra.InitRedisClient(cfg.Redis)
	producer, err := infra.InitKafkaProducer(cfg.Kafka)
	if err != nil {
		logger.Log.Fatal("[SERVER] Kafka producer initialization failed", zap.Error(err))
	}
	manager := ws.NewManager(cfg.WS, cfg.Kafka.Topic, rdb, producer)
	go manager.Start()
	logger.Log.Info("[SERVER] WebSocket manager started",
		zap.Duration("broadcast_interval", cfg.WS.BroadcastInterval),
		zap.Duration("online_ttl", cfg.WS.OnlineTTL),
	)

	// 5. Setup API Handlers (Dependency Injection)
	// We pass the manager and service into the handler.
	blacklist := auth.NewRedisBlacklist(rdb)
	sessions := ws.NewSessions(rdb, blacklist)
	if err := sessions.Start(context.Background()); err != nil {
		logger.Log.Fatal("[SERVER] Revocation subscription failed", zap.Error(err))
	}
	defer sessions.Close()
	chatHandler := api.NewChatHandler(chatService, manager, sessions)
	authHandler := api.NewAuthHandler(service.NewAuthService(repo.NewUserRepo(db)), tokens, blacklist)
	if cfg.Server.SkipUserLookup {
		// 压测开关：把用户表查询从握手路径上摘掉。
		authHandler.DisableUserLookup()
		logger.Log.Warn("[SERVER] 已关闭用户存在性查询，仅应用于压测；对外服务不要开启")
	}

	// 6. Init Router
	// r := gin.Default()
	//blank slate
	r := gin.New()
	// Manually attach Recovery middleware (Critical for preventing server crash on panic)
	r.Use(gin.Recovery())

	// 健康检查仅在依赖初始化完成并开始监听后可访问。
	// 匿名处理函数：c 是 Gin 请求上下文；无返回值，输出进程就绪状态。
	r.GET("/healthz", func(c *gin.Context) { c.JSON(200, gin.H{"status": "ok"}) })

	// WebSocket Route
	r.POST("/api/v1/auth/register", authHandler.Register)
	r.POST("/api/v1/auth/login", authHandler.Login)
	r.POST("/api/v1/auth/logout", authHandler.Logout)
	r.GET("/api/v1/users/me", authHandler.RequireAuth(), authHandler.Me)
	r.GET("/ws", authHandler.RequireAuth(), chatHandler.ConnectWebSocket)

	addr := ":" + cfg.Server.Port
	if err := r.Run(addr); err != nil {
		logger.Log.Fatal("[SERVER]Server startup failed", zap.Error(err))
	}
	logger.Log.Info("[SERVER]Server listening", zap.String("address", addr))
}
