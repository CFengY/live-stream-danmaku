package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sync"        //sync.WaitGroup wait for all done
	"sync/atomic" //data race,memory visibility,better than sync.Mutex

	//so fast because of utilizing CPU hardware insturctions
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"

	"github.com/CFengY/livestream-danmaku/internal/config"
	"github.com/CFengY/livestream-danmaku/internal/logger"
	"github.com/CFengY/livestream-danmaku/internal/model"
)

// Metrics (Atomic counters for thread-safety)
var (
	connectedCount    int64 // Total currently connected clients
	msgSentCount      int64 // Total messages sent (Cumulative)
	msgRecvCount      int64 // Total messages received (Cumulative)
	errorCount        int64 // Total errors occurred
	expectedRecvCount int64 // Sum of (1 sent * room_size) at the moment of sending
)

// benchCfg 保存本次运行的压测参数。
//
// 在 main 里于启动任何 goroutine 之前写入，之后只读；monitor 与 runBot 直接读它，
// 避免把六个参数层层透传。目标服务按 Round-Robin 均摊到 benchCfg.Hosts。
var benchCfg config.BenchmarkConfig

// visitedFlags 返回本次运行中被显式设置过的 flag 名集合。
//
// 只有显式设置过的 flag 才应覆盖配置文件：否则 flag 的默认值会盖掉配置里的值。
func visitedFlags() map[string]bool {
	visited := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	return visited
}

// main 启动携带 JWT 的 WebSocket 压测客户端，并启动统计任务。
//
// 参数：无函数参数；-c、-r、-token 分别覆盖配置里的 benchmark.total_clients、
// benchmark.message_interval 与 benchmark.token（后者默认取自环境变量 DANMAKU_TOKEN）。
// 返回：无返回值；持续执行压测，缺少 token 时记录致命日志并退出。
func main() {
	// 1. Parse command line flags
	// maximum capacity is 56,460 because of non-infinite number of ports on this laptop
	defaultConfig := flag.String("config-default", config.DefaultPath, "默认配置层路径")
	configPath := flag.String("config", config.OverlayPath, "本地覆盖层路径，可以不存在")
	clients := flag.Int("c", 0, "并发连接数，覆盖配置文件里的 benchmark.total_clients")
	rate := flag.Duration("r", 0, "每个客户端的发送间隔，覆盖配置文件")
	token := flag.String("token", "", "所有压测连接共用的 JWT，覆盖配置文件与环境变量")
	flag.Parse()

	// 配置必须先于 logger 加载：日志格式本身是配置项。
	visited := visitedFlags()
	cfg, err := config.Load(*defaultConfig, *configPath, visited["config"])
	if err != nil {
		fmt.Fprintf(os.Stderr, "[BENCHMARK] 配置加载失败: %v\n", err)
		os.Exit(1)
	}
	if visited["c"] {
		cfg.Benchmark.TotalClients = *clients
	}
	if visited["r"] {
		cfg.Benchmark.MessageInterval = *rate
	}
	if visited["token"] {
		cfg.Benchmark.Token = *token
	}
	benchCfg = cfg.Benchmark

	// 2. Initialize Logger
	logger.InitLogger(cfg.Log.Env)
	defer logger.Sync()
	if benchCfg.Token == "" {
		logger.Log.Fatal("Set DANMAKU_TOKEN or pass -token after logging in")
	}

	logger.Log.Info("[BENCHMARK] Starting...",
		zap.Int("total_conns", benchCfg.TotalClients),
		zap.Float64("active_ratio", benchCfg.ActiveUserRatio),  // Percentage of users who actually speak
		zap.Duration("avg_interval", benchCfg.MessageInterval), // Base interval before jitter
		zap.Int("room_cap", benchCfg.RoomCapacity),             // Users per room
		zap.Duration("report_interval", benchCfg.ReportInterval),
		zap.Strings("target_servers", benchCfg.Hosts),
	)

	// 3. Start Monitor Goroutine (Prints stats every 1 second)
	go monitor()

	// 4. Start Clients
	// Use a WaitGroup to wait for all clients (though we likely run until Ctrl+C)
	var wg sync.WaitGroup
	wg.Add(benchCfg.TotalClients)

	// Control the startup rate to avoid "connection refused" or OS limits
	rampUpTicker := time.NewTicker(benchCfg.RampUpSpeed)
	defer rampUpTicker.Stop()

	for i := 0; i < benchCfg.TotalClients; i++ {
		<-rampUpTicker.C // Wait a bit before starting next client
		go func(id int) {
			//decr counter by 1
			defer wg.Done()

			// Round-Robin Load Balancing
			// ID 0 -> 8081, ID 1 -> 8082, ID 2 -> 8081...
			host := benchCfg.Hosts[id%len(benchCfg.Hosts)]

			runBot(host, id, benchCfg.MessageInterval)
		}(i)
	}

	wg.Wait()

	// 5. Handle Shutdown Signal (Ctrl+C)
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	logger.Log.Info("[BENCHMARK] Stopping...")
}

// monitor 每秒统计连接与弹幕收发数量，并按 ReportInterval 输出窗口报告。
//
// 参数：无参数；读取压测共享的原子计数器。
// 返回：无返回值；持续输出统计日志，预期接收量仅适用于单房间场景，差额不等同于确认丢包。
func monitor() {
	logger.Log.Info(
		"[BENCHMARK] The following periodic statistics are accurate only when running with a single room.")
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	//every second
	var lastSent, lastRecv int64
	var (
		winStartSent int64
		winStartRecv int64
		winStartExp  int64
		winStartErr  int64
	)
	secondsCounter := 0
	for range ticker.C {
		currConn := atomic.LoadInt64(&connectedCount)
		currSent := atomic.LoadInt64(&msgSentCount)
		currRecv := atomic.LoadInt64(&msgRecvCount)
		currExp := atomic.LoadInt64(&expectedRecvCount)
		currErr := atomic.LoadInt64(&errorCount)

		// Calculate QPS (Queries Per Second)
		sentRate := currSent - lastSent // Messages sent per second
		recvRate := currRecv - lastRecv // Messages received per second
		lastSent, lastRecv = currSent, currRecv

		lag := currExp - currRecv // Current total outstanding messages (Expected - Received)
		var totalLossRate float64 // Cumulative loss rate since benchmark start
		if currExp > 0 {
			totalLossRate = float64(currExp-currRecv) / float64(currExp) * 100
		}

		logger.Log.Info("[STATS]",
			zap.Int64("Conns", currConn),
			zap.Int64("Sent/s", sentRate),
			zap.Int64("Recv/s", recvRate),
			zap.Int64("CurrentLag", lag), // "In-flight" or "backlog" messages
			zap.Int64("Errs", currErr),
			zap.String("TotalLoss%", fmt.Sprintf("%.2f%%", totalLossRate)),
		)

		secondsCounter++
		if secondsCounter >= int(benchCfg.ReportInterval.Seconds()) {
			// Calculate deltas for the current reporting window
			winSent := currSent - winStartSent // Source messages sent in this window
			winExp := currExp - winStartExp    // Theoretical total messages expected in this window
			winRecv := currRecv - winStartRecv // Actual total messages received in this window
			winErr := currErr - winStartErr    // Errors occurred in this window
			// Net loss/gain in messages for this window
			// A negative value means more messages were received than expected in this window (catching up on lag)
			winNetLoss := winExp - winRecv
			var winLossRate float64 // Loss rate specific to this window
			if winExp > 0 {
				winLossRate = float64(winNetLoss) / float64(winExp) * 100
			}
			// Average received QPS for this window
			duration := float64(secondsCounter) // The actual duration of this window in seconds
			avgRecvQPS := float64(winRecv) / duration

			logger.Log.Info("[PERIODIC REPORT]",
				zap.Int64("Win_Sent", winSent),       // Source messages sent by bots
				zap.Int64("Win_Expected", winExp),    // Theoretical total fan-out messages
				zap.Int64("Win_Received", winRecv),   // Total messages received by all bots
				zap.Int64("Win_NetLoss", winNetLoss), // Net loss in this window (can be negative if catching up)
				zap.String("Win_LossRate", fmt.Sprintf("%.2f%%", winLossRate)),
				zap.Int64("Win_AvgRecvQPS", int64(avgRecvQPS)),
				zap.Int64("Win_Errors", winErr),
				zap.Int64("CurrentLag", lag), // Snapshot of current backlog/in-flight messages
			)
			// Reset window start values for the next period
			winStartSent, winStartRecv, winStartExp, winStartErr = currSent, currRecv, currExp, currErr
			secondsCounter = 0
		}
	}
}

// runBot 模拟单个已认证客户端，建立连接、接收广播，并按随机角色决定是否发送弹幕。
//
// 参数：host：目标服务的主机和端口；id：机器人序号，仅用于房间分配和日志，不是认证用户 ID；interval：发言者的平均发送间隔。
// 返回：无返回值；连接失败或读取结束时退出，并更新连接及错误计数。
func runBot(host string, id int, interval time.Duration) {
	// 1. Distribute bots into different rooms based on RoomCapacity
	roomID := fmt.Sprintf(benchCfg.RoomPrefix, id/benchCfg.RoomCapacity)

	// Build WebSocket URL with authentication params
	u := url.URL{Scheme: "ws", Host: host, Path: "/ws"}
	q := u.Query()
	q.Set("room", roomID)
	u.RawQuery = q.Encode()

	// 2. Connect to Server
	c, _, err := websocket.DefaultDialer.Dial(u.String(), http.Header{"Authorization": []string{"Bearer " + benchCfg.Token}})
	if err != nil {
		atomic.AddInt64(&errorCount, 1)
		logger.Log.Error("Dial error", zap.Error(err)) // Too noisy for benchmark
		return
	}

	// Update counter
	atomic.AddInt64(&connectedCount, 1)

	defer func() {
		c.Close()
		atomic.AddInt64(&connectedCount, -1)
	}()

	//exit with channel assist
	done := make(chan struct{})

	// 3. Start Read Loop (Consume and discard messages to keep connection alive)
	//
	// 两个要点，都是为了让压测测的是服务端而不是它自己：
	//   - 不用 c.ReadMessage()：它内部是 io.ReadAll，每条消息都新分配一块缓冲，
	//     5000 连接跑起来之后这些分配本身就会成为瓶颈。
	//   - 服务端会把多条弹幕合并进同一帧（见 internal/ws/client.go 的写合并），
	//     帧内用换行分隔，所以按 \n 切开逐条计数。
	go func() {
		defer close(done)
		buf := make([]byte, 0, 1024)
		// 只需要判别类型。用一个只有 Type 的结构体解析，避开 WsPacket 里
		// RawMessage 对 Data 的整块拷贝——那是每条消息一次分配。
		var probe struct {
			Type int `json:"type"`
		}
		for {
			_, reader, err := c.NextReader()
			if err != nil {
				atomic.AddInt64(&errorCount, 1)
				logger.Log.Warn("[BENCHMARK] Read loop exited due to error",
					zap.Int("bot_id", id),
					zap.Error(err))
				c.Close()
				return
			}
			buf, err = readFrame(reader, buf)
			if err != nil {
				atomic.AddInt64(&errorCount, 1)
				c.Close()
				return
			}
			for _, line := range bytes.Split(buf, frameDelimiter) {
				if len(line) == 0 {
					continue
				}
				if err := json.Unmarshal(line, &probe); err == nil && probe.Type == model.TypeDanmaku {
					//more accurate loss calculation
					atomic.AddInt64(&msgRecvCount, 1)
				}
			}
		}
	}()

	// 3. Realistic Behavior Simulation
	// Only a subset of users (ActiveUserRatio) will send messages.
	isTalker := rand.Float64() < benchCfg.ActiveUserRatio
	if !isTalker {
		// Lurker: Just stay online and listen (the read loop handles it)
		<-done
		return
	}
	// Talker: Send messages with Jitter
	// ticker := time.NewTicker(interval)
	// defer ticker.Stop()

	for {
		// Calculate a sleep duration centered around 'interval' with jitter
		// Factor (0.5 + rand.Float64()) gives a range of 0.5 to 1.5, averaging 1.0.
		// So, the average send interval will be 'interval'.
		sleepDuration := time.Duration(float64(interval) * (0.5 + rand.Float64()))
		select {
		case <-done:
			return
		case <-time.After(sleepDuration): // Wait for the calculated sleep duration
			sendDanmaku(c, roomID)
			// sendLike(c, roomID)
		}
	}
	// Start Write Loop (Send Danmaku periodically)
	// Add some jitter to avoid all bots sending at the exact same millisecond
	// time.Sleep(time.Duration(rand.Intn(1000)) * time.Millisecond)
}

var globalMsgSeq int64

// sendDanmaku 生成带递增编号的测试弹幕并发送，成功后累计发送数和预期广播接收数。
//
// 参数：c：机器人 WebSocket 连接；roomID：目标房间标识。
// 返回：无返回值；发送失败时更新错误计数并记录日志，成功入网不代表服务端已持久化。
func sendDanmaku(c *websocket.Conn, roomID string) {
	// 1. Create the Payload (The content)
	seqID := atomic.AddInt64(&globalMsgSeq, 1)
	msgContent := model.DanmakuMessage{
		Content: fmt.Sprintf("bench-msg-%d", seqID),
	}
	dataBytes, _ := json.Marshal(msgContent)

	// 2. Wrap in Envelope (WsPacket)
	packet := model.WsPacket{
		Type:   model.TypeDanmaku,
		RoomID: roomID,
		Data:   dataBytes,
	}

	// 3. Serialize and Send
	if err := c.WriteJSON(packet); err != nil {
		atomic.AddInt64(&errorCount, 1)
		logger.Log.Warn("[BENCHMARK] Failed to send danmaku", zap.Error(err))
		return
	}

	atomic.AddInt64(&msgSentCount, 1)
	atomic.AddInt64(&expectedRecvCount, atomic.LoadInt64(&connectedCount))
}

// sendLike 生成 1–20 次随机点赞并发送；当前压测主循环未启用此函数。
//
// 参数：c：机器人 WebSocket 连接；roomID：目标房间标识。
// 返回：无返回值；成功时累计发送计数，失败时累计错误并记录日志。
func sendLike(c *websocket.Conn, roomID string) {
	count := rand.Intn(20) + 1

	msgContent := model.Like{
		Count: uint64(count),
	}
	dataBytes, _ := json.Marshal(msgContent)

	packet := model.WsPacket{
		Type:   model.ActionLike,
		RoomID: roomID,
		Data:   dataBytes,
	}

	if err := c.WriteJSON(packet); err != nil {
		atomic.AddInt64(&errorCount, 1)
		logger.Log.Warn("[BENCHMARK] Failed to send like", zap.Error(err))
		return
	}

	atomic.AddInt64(&msgSentCount, 1)
}

// frameDelimiter 与服务端写合并用的分隔符对应，见 internal/ws/client.go。
var frameDelimiter = []byte{'\n'}

// readFrame 把一帧完整读进 buf，并复用它的底层数组。
//
// 参数：r：帧读取器；buf：上次用过的缓冲，可以为 nil。
// 返回：[]byte：本帧内容，与传入的 buf 共享底层数组；error：读取失败时的错误。
//
// 用它替代 conn.ReadMessage()：后者内部是 io.ReadAll，每条消息都新分配一块，
// 压测跑满之后分配和 GC 会成为压测工具自身的瓶颈。
func readFrame(r io.Reader, buf []byte) ([]byte, error) {
	buf = buf[:0]
	for {
		if len(buf) == cap(buf) {
			grown := make([]byte, len(buf), cap(buf)*2+64)
			copy(grown, buf)
			buf = grown
		}
		n, err := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			return buf, nil
		}
		if err != nil {
			return buf, err
		}
	}
}
