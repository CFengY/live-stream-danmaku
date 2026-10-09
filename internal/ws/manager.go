package ws

import (
	"context" // context is used to manage the lifecycle of the Redis client
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time" //broadcast stats data timer

	"github.com/CFengY/livestream-danmaku/internal/config"
	"github.com/CFengY/livestream-danmaku/internal/infra"
	"github.com/CFengY/livestream-danmaku/internal/logger"
	"github.com/CFengY/livestream-danmaku/internal/model"
	"github.com/IBM/sarama" //driver for apache Kafka clients lib
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Job structure
type BroadcastJob struct {
	Clients []*Client // The slice obtained from Pool
	Payload []byte
}

// Manager is responsible for managing all websocket clients and the Redis connection
type Manager struct {
	// ServerID is a unique identifier for this running instance.
	// It is used to separate stats in Redis.
	ServerID string

	// Register channel: when a new client joins, send the client pointer to the channel
	Register chan *Client

	// Unregister channel: when a client disconnects, send the client pointer to the channel
	Unregister chan *Client

	// Broadcast channel: when a new message is to be broadcast, send the []byte to the channel
	Broadcast chan *model.WsPacket

	// Rooms: Map of RoomID -> Set of Clients
	Rooms map[string]map[*Client]struct{}

	//Store cancel functions to stop Redis subscriptions
	cancelSub map[string]context.CancelFunc

	mu sync.RWMutex // Protects the Rooms map

	//Read and write mutex lock
	//RLock() when multiple routines read room map to broadcast simultaneously,
	//non blocking

	// Reducing GC pressure by avoiding frequent make([]*Client).
	clientPool sync.Pool
	// Channel to distribute broadcast tasks to background workers
	broadcastJobChan chan *BroadcastJob

	// Map of RoomID -> Count of likes
	localLikes map[string]uint64
	likesMu    sync.Mutex

	// RedisClient: the connection to the Redis server.
	RedisClient *redis.Client

	// KafkaProducer sarama.SyncProducer
	KafkaProducer sarama.AsyncProducer

	// kafkaTopic 是弹幕持久化的目标主题，由配置注入。
	kafkaTopic string

	// 以下参数来自 config.WSConfig，构造时写入，运行期只读。
	workerCount        int
	broadcastInterval  time.Duration
	onlineTTL          time.Duration
	clientSendChanSize int
	writeBatchMax      int

	// 丢弃计数。热路径只累加，由 statsTicker 定期汇总成一行日志——
	// 过载时丢弃速率可以到百万/秒，在那里逐条打日志会把过载放大成日志风暴。
	dropCount        atomic.Uint64
	jobDropCount     atomic.Uint64
	publishDropCount atomic.Uint64

	// publishChan 把 Redis 发布从 Start 热循环里挪出来，由 runPublisher 批量执行。
	// 见 processDanmaku 里的说明。
	publishChan chan publishJob
	publishMax  int
}

// publishJob 是一条待发布到 Redis 房间频道的弹幕。
type publishJob struct {
	roomID  string
	payload []byte
}

// NewClient 按本实例配置构造客户端。
//
// 参数：uid：认证用户 ID；name：用户名；room：房间号；conn：已升级的连接。
// 返回：*Client：尚未注册到 Manager 的客户端。
//
// 这样 api 层不必知道 ws 的缓冲与合批参数，构造方式仍归 ws 包管。
func (m *Manager) NewClient(uid uint64, name, room string, conn *websocket.Conn) *Client {
	client := NewClient(uid, name, room, conn, m.clientSendChanSize)
	// 必须在 WritePump 启动之前写入；调用方是注册后再起 pump，顺序有保证。
	client.writeBatchMax = m.writeBatchMax
	return client
}

// NewManager 创建房间与连接管理器。
//
// 参数：cfg：广播 worker 数、各 channel 容量、广播间隔与在线心跳 TTL；
// kafkaTopic：弹幕持久化主题；rdb：共享 Redis 客户端；producer：异步 Kafka 生产者。
// 返回：*Manager：已按配置初始化好 channel 与复用池的管理器。
//
// Redis 与 Kafka 连接由调用方创建并注入，Manager 不再自建连接，
// 这样配置来源与连接生命周期都留在 main 里。
func NewManager(cfg config.WSConfig, kafkaTopic string, rdb *redis.Client, producer sarama.AsyncProducer) *Manager {
	// Generate a unique ID for this server instance.
	// In k8s, you might use os.Hostname().
	// Here we use Hostname + Random Int to ensure uniqueness during local restarts.
	hostname, _ := os.Hostname()
	serverID := fmt.Sprintf("%s-%d", hostname, rand.Intn(100000))

	return &Manager{
		ServerID:   serverID,
		Register:   make(chan *Client),
		Unregister: make(chan *Client),
		Broadcast:  make(chan *model.WsPacket, cfg.BroadcastChanSize), // Buffer to handle spikes
		localLikes: make(map[string]uint64),
		Rooms:      make(map[string]map[*Client]struct{}),
		cancelSub:  make(map[string]context.CancelFunc),
		clientPool: sync.Pool{
			New: func() interface{} {
				// Pre-allocate a reasonable capacity
				// It will grow automatically if needed.
				return make([]*Client, 0, cfg.ClientPoolCap)
			},
		},
		// Initialize Job Channel
		broadcastJobChan:   make(chan *BroadcastJob, cfg.JobChanSize),
		RedisClient:        rdb,
		KafkaProducer:      producer,
		kafkaTopic:         kafkaTopic,
		workerCount:        cfg.WorkerCount,
		broadcastInterval:  cfg.BroadcastInterval,
		onlineTTL:          cfg.OnlineTTL,
		clientSendChanSize: cfg.ClientSendChanSize,
		writeBatchMax:      cfg.WriteBatchMax,
		publishChan:        make(chan publishJob, cfg.BroadcastChanSize),
		publishMax:         cfg.PublishBatchMax,
	}
}

// Creates the main loop for the manager.
func (m *Manager) Start() {
	logger.Log.Info("[MANAGER] Multi-room Manager started")
	m.StartWorkers()
	// 发布单独一个 goroutine，不占 Start 循环的时间片，见 processDanmaku。
	go m.runPublisher()
	statsTicker := time.NewTicker(m.broadcastInterval)
	defer statsTicker.Stop()

	for {
		select {
		case client := <-m.Register:
			m.handleRegister(client)
		case client := <-m.Unregister:
			m.handleUnregister(client)
		case packet := <-m.Broadcast:
			m.handleBroadcast(packet)
		case <-statsTicker.C:
			m.reportDrops()
			// Do NOT call m.broadcastStats() directly here.
			// broadcastStats involves Redis I/O and loops through all rooms.
			// If run synchronously, it blocks the Register/Unregister channels,
			// causing a bottleneck (Head-of-Line Blocking).
			go m.broadcastStats()
		}
	}
}

// reportDrops 把这一周期的丢弃数汇总成一行日志。
//
// 参数：接收者 m 是管理器，无普通参数。
// 返回：无；本周期没有丢弃时不输出任何日志。
//
// 丢弃放在热路径上逐条记录是不可行的：过载时每秒可以丢上百万条，
// 日志本身会成为最大的瓶颈，把"过载"放大成"雪崩"。
func (m *Manager) reportDrops() {
	if dropped := m.dropCount.Swap(0); dropped > 0 {
		logger.Log.Warn("[MANAGER] 客户端缓冲满，本周期丢弃",
			zap.Uint64("count", dropped))
	}
	if dropped := m.jobDropCount.Swap(0); dropped > 0 {
		logger.Log.Warn("[MANAGER] 广播任务队列满，本周期丢弃",
			zap.Uint64("count", dropped))
	}
	if dropped := m.publishDropCount.Swap(0); dropped > 0 {
		logger.Log.Warn("[MANAGER] 发布队列满，本周期丢弃",
			zap.Uint64("count", dropped))
	}
}

// StartWorkers should be called inside Manager.Start()
func (m *Manager) StartWorkers() {
	for i := 0; i < m.workerCount; i++ {
		go m.broadcastWorker()
	}
}

// broadcastWorker consumes jobs from the channel and sends messages to clients.
func (m *Manager) broadcastWorker() {
	for job := range m.broadcastJobChan {
		// 1. Iterate and Send
		for _, client := range job.Clients {
			m.safeSend(client, job.Payload)
		}

		// 2. Return the slice to the Pool HERE
		// The worker is responsible for cleanup
		m.clientPool.Put(job.Clients)
	}
}

// safeSend attempts to send a message without panicking
func (m *Manager) safeSend(client *Client, payload []byte) {
	// no more panic cause manager will not close send channel
	// defer func() {
	// 	if r := recover(); r != nil {
	// 		// Just catch the panic if the channel was closed
	// 		// This is a last-resort protection  (though we try to avoid closing Send)
	// 		logger.Log.Warn("[MANAGER] Panic in safeSend", zap.Any("recover", r))
	// 	}
	// }()

	select {
	case client.Send <- payload:
		client.markSent()
	default:
		// Buffer full, skip this client.
		//
		// 这里只累加计数，不打日志：过载时丢弃速率可以到百万/秒，
		// 在热路径上打日志会让日志本身成为最大瓶颈（zap 的输出是加锁串行的，
		// 100 个 worker 会一起堵在那里），把过载放大成雪崩。
		// 汇总输出见 reportDrops。
		m.dropCount.Add(1)
		if client.markDropped() {
			// 连续这么多轮一条都没能入队，说明这个连接已经跟不上了。
			// 断开它，而不是让它永远占着每次广播的遍历开销。
			client.Close()
		}
	}
}

func (m *Manager) handleRegister(client *Client) {
	//write lock
	m.mu.Lock()
	defer m.mu.Unlock()

	// 1. Initialize room map if it's the first client in this room on THIS server
	if _, ok := m.Rooms[client.RoomID]; !ok {
		m.Rooms[client.RoomID] = make(map[*Client]struct{})
		// 1. Create a cancelable context for this room's subscription
		// no timeout:cancel() is called when empty room,server closing or unsubscribe
		ctx, cancel := context.WithCancel(context.Background())
		m.cancelSub[client.RoomID] = cancel
		// 2. Start a background goroutine to listen to THIS room's Redis channel
		// Pass context to subscriber
		go m.subscribeToRoom(ctx, client.RoomID)
		logger.Log.Info("[MANAGER] New room created on server", zap.String("room", client.RoomID))
	}

	//struct{} is type,second {} is initializing instance
	m.Rooms[client.RoomID][client] = struct{}{}

	// Async Redis update: Online Count
	// because Incr involves network I/O,TCP round trip,queue in redis,
	// potentially blocking,timeout,shaking etc.
	// go infra.UpdateOnlineCount(m.RedisClient, client.RoomID, 1)
	// Reason: We use heartbeat in broadcastStats now.
	// logger.Log.Info("[MANAGER] Client registered",
	// 	zap.Uint64("uid", client.UserID),
	// 	zap.String("room", client.RoomID),
	// 	zap.Int("total", len(m.Rooms[client.RoomID])))
}
func (m *Manager) handleUnregister(client *Client) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if clients, ok := m.Rooms[client.RoomID]; ok { // 如果该房间存在
		if _, ok := clients[client]; ok { // 如果房间里存在该客户端（即用户）
			delete(clients, client) // 删除该客户端
			// Do NOT close(client.Send) here if workers are still using it.
			// close(client.Send)
			client.Close() // 关闭客户端
			// logger.Log.Info(
			// 	"[MANAGER] Client disconnected",
			// 	zap.Uint64("userID", client.UserID),
			// 	zap.Int("total", len(clients)),
			// )
			// Clean up room and STOP subscription if last client leaves
			if len(clients) == 0 { // 如果是最后一个用户
				delete(m.Rooms, client.RoomID) // 删除这个房间
				if cancel, exists := m.cancelSub[client.RoomID]; exists {
					cancel()                           // Signals subscribeToRoom to exit
					delete(m.cancelSub, client.RoomID) // 取消这个房间的订阅
					logger.Log.Info("[MANAGER] Room subscription stopped", zap.String("room", client.RoomID))
				}
			}
			// Async Redis update: Decr Online Count
			// go infra.UpdateOnlineCount(m.RedisClient, client.RoomID, -1)
			// We use heartbeat in broadcastStats now.
		}
	}
}
func (m *Manager) handleBroadcast(packet *model.WsPacket) {
	// Serialize the envelope for distribution
	payload, err := json.Marshal(packet)
	if err != nil {
		logger.Log.Error("[MANAGER] Marshal failed", zap.Error(err))
		return
	}

	switch packet.Type {
	// Case A: Danmaku (User generated)
	// Send to Redis (so other servers see it).
	// Send to Kafka (for history storage).
	// Note: We do NOT call m.broadcastToLocalClients here.
	// Why? Because Redis Sub goroutine will receive it and call broadcastToLocalClients.
	// If we call it here, the local user will see the message twice!
	case model.TypeDanmaku:
		m.processDanmaku(packet.RoomID, payload)
	// Case B: Like (User generated)
	// Send to Redis (real-time).
	// Skip Kafka (usually likes are just counters, detailed logs might not be needed).
	case model.ActionLike:
	// that is not gonna happen cause like packet will not be sent in broadcast channel
	// m.processLike(packet)
	// Case A: Stats (Generated locally, sent locally)
	// Do NOT send to Redis (avoids broadcast storm).
	// Do NOT send to Kafka (no need to save transient stats).
	case model.TypeStats:
		m.broadcastToLocalClients(packet.RoomID, payload)
	default:
		logger.Log.Warn("[MANAGER] Unknown packet type", zap.Int("type", packet.Type))
	}
}

// processDanmaku handles user messages.
// Strategy: Persist to Kafka + Broadcast to All Servers (via Redis).
func (m *Manager) processDanmaku(roomID string, data []byte) {
	// 1. Persistence (Kafka)
	// 异步 producer：这里只是一次带缓冲的 channel 发送，不涉及网络往返。
	infra.PushToInput(m.KafkaProducer, m.kafkaTopic, data)

	// 2. Distribution (Redis Pub/Sub)
	// This ensures clients on other servers also receive this danmaku.
	//
	// 发布不在这条路径上同步做。handleBroadcast 跑在 Manager 唯一的 Start
	// 循环上，而那个循环同时负责 Register / Unregister / Broadcast——
	// 在它里面放一次同步网络往返，整机吞吐就被压到 1/往返延迟 条每秒。
	//
	// 实测（5000 连接压测）：每条同步 Publish 在这个循环里耗时 13ms，
	// 循环只能处理 77 条/秒，而压测端在发 290 条/秒；把这次调用去掉后
	// 同一循环能处理 313 条/秒，即完全跟得上。Redis 自身执行 PUBLISH
	// 只花 2.55µs，所以代价几乎全在往返与等待上。
	//
	// 这里只做一次非阻塞入队，真正的发布由 runPublisher 攒批后一次往返发出。
	select {
	case m.publishChan <- publishJob{roomID: roomID, payload: data}:
	default:
		// 发布队列也满，说明 Redis 持续跟不上，只能丢掉这条广播。
		m.publishDropCount.Add(1)
	}
}

// runPublisher 从 publishChan 取弹幕，攒批后一次往返发到 Redis。
//
// 参数：接收者 m 是管理器，无普通参数。
// 返回：无；通道关闭时退出。
func (m *Manager) runPublisher() {
	batch := make([]infra.RoomMessage, 0, m.publishMax)
	for job := range m.publishChan {
		batch = m.collectPublish(batch[:0], job)
		if err := infra.PublishBatch(m.RedisClient, batch); err != nil {
			logger.Log.Error("[MANAGER] 批量发布失败", zap.Error(err))
		}
	}
}

// collectPublish 把 publishChan 里已经排队的任务尽量并进同一批。
//
// 参数：batch：复用的切片；first：已经取出的第一条。
// 返回：[]infra.RoomMessage：本批要发布的消息，至少包含 first。
//
// 只用非阻塞读取：队列空就立刻发，所以消息不多时不会为了凑批而增加延迟。
func (m *Manager) collectPublish(batch []infra.RoomMessage, first publishJob) []infra.RoomMessage {
	batch = append(batch, infra.RoomMessage{RoomID: first.roomID, Payload: first.payload})
	for len(batch) < m.publishMax {
		select {
		case next := <-m.publishChan:
			batch = append(batch, infra.RoomMessage{RoomID: next.roomID, Payload: next.payload})
		default:
			return batch
		}
	}
	return batch
}

// processLike handles user likes.
// Strategy: Update State (Redis KV). Do NOT broadcast every single like to save bandwidth.
// The Ticker will pick up the new count later.
// func (m *Manager) processLike(packet *model.WsPacket) {
// 	// 1. Business Logic: Increment Redis Counter
// 	// We need to peek inside the Data to know the "Count"
// 	var cmd model.Like
// 	if err := json.Unmarshal(packet.Data, &cmd); err == nil {
// 		// Only update the counter in Redis.
// 		go infra.IncrRoomLikes(m.RedisClient, packet.RoomID, cmd.Count)
// 	}
// }

// broadcastStats fetches stats for ALL active rooms and sends updates locally.
func (m *Manager) broadcastStats() {
	// logger.Log.Info("[MANAGER]BroadcastStats called")

	m.likesMu.Lock()
	currentBatchLikes := m.localLikes
	m.localLikes = make(map[string]uint64)
	m.likesMu.Unlock()

	// 1. Iterate over all active rooms on this server
	// We need to fetch and broadcast stats for EACH room separately.
	m.mu.RLock()
	localStats := make(map[string]int)
	for roomID, clients := range m.Rooms {
		localStats[roomID] = len(clients)
	}

	m.mu.RUnlock()

	// 心跳 TTL 由配置提供，加载时已保证它大于两倍的广播间隔。
	reportTTL := m.onlineTTL

	for roomID, count := range localStats {
		// online, likes := infra.GetRoomStats(m.RedisClient, roomID)

		// STEP A: Report "I am alive and I have X users" to Redis
		// This overwrites any previous value for this server.
		// If this server crashes, this key will expire in 5 seconds.
		infra.UpdateServerOnline(m.RedisClient, roomID, m.ServerID, count, reportTTL)
		if likesDelta, ok := currentBatchLikes[roomID]; ok && likesDelta > 0 {
			go infra.IncrRoomLikes(m.RedisClient, roomID, likesDelta)
		}
		// STEP B: Fetch the global total (Sum of all servers)
		// We ignore likes for now as requested.
		totalOnline := infra.GetTotalOnline(m.RedisClient, roomID)
		totalLikes := infra.GetRoomLikes(m.RedisClient, roomID)
		stats := model.StatsData{
			Online: totalOnline,
			Likes:  totalLikes,
		}
		logger.Log.Info("[MANAGER] Room Stats",
			zap.String("roomID", roomID),
			zap.Uint64("likes", totalLikes),
			zap.Uint64("online", totalOnline),
		)
		dataBytes, _ := json.Marshal(stats)

		// Create packet
		packet := &model.WsPacket{
			Type:   model.TypeStats,
			RoomID: roomID,
			Data:   dataBytes,
		}

		payload, err := json.Marshal(packet)
		if err != nil {
			logger.Log.Error("[MANAGER] Marshal stats packet failed", zap.Error(err))
			continue
		}
		// Non-blocking send to self (avoid deadlock if channel is full)
		// select {
		// case m.Broadcast <- packet:
		// default:
		// 	logger.Log.Warn("[MANAGER] Broadcast channel full, skipping stats", zap.String("room", roomID))
		// }

		m.broadcastToLocalClients(roomID, payload)
	}
}

// subscribeToRoom listens to a specific Redis channel for a room
func (m *Manager) subscribeToRoom(ctx context.Context, roomID string) {
	// Channel name: e.g., "room:1001:pubsub"
	channelName := fmt.Sprintf(infra.KeyRoomPubSub, roomID)
	//context.Background(): a default context that never cancels, never expires, and has no values.
	//or context.WithTimeOut(...,3*time.Second)
	//here ctx is cancellable
	pubsub := m.RedisClient.Subscribe(ctx, channelName)
	defer pubsub.Close()
	// Go channel to receive Redis messages(read only)
	ch := pubsub.Channel()

	for {
		select {
		case <-ctx.Done():
			// Graceful exit when cancel() is called
			// logger.Log.Info("[MANAGER SUB] unsubscribing to room",
			// 	zap.String("room", roomID),
			// )
			return
		// Loop over messages received from Redis.
		// case _, ok := <-ch:
		case msg, ok := <-ch:
			if !ok {
				return
			}
			// msg.Payload is the JSON string
			// Now we broadcast this message to all local clients in this room.
			m.broadcastToLocalClients(roomID, []byte(msg.Payload))
		}
	}
}

// broadcastToLocalClients sends raw bytes to all clients in a specific room.
func (m *Manager) broadcastToLocalClients(roomID string, payload []byte) {
	//read lock
	m.mu.RLock()
	clients, ok := m.Rooms[roomID] //获取该房间的所有客户端（即用户）
	if !ok {                       // 如果该房间不存在
		m.mu.RUnlock()
		return
	}
	// Get from pool
	targetClients := m.clientPool.Get().([]*Client)
	targetClients = targetClients[:0] // Reset length
	for c := range clients {
		targetClients = append(targetClients, c)
	}
	m.mu.RUnlock()

	job := &BroadcastJob{ // 创建广播任务
		Clients: targetClients,
		Payload: payload,
	}
	// 4. Non-blocking Dispatch to Workers
	select {
	case m.broadcastJobChan <- job: // 一般情况下都走这个case
		// Success: Worker will handle it
	default:
		// Failsafe: If workers are too slow, we must drop the job
		// and return the slice to pool immediately to prevent leak.
		// 同样只计数不打日志，理由见 safeSend。
		m.jobDropCount.Add(1)
		m.clientPool.Put(targetClients)
	}
	// Sending to clients outside of Global Lock
	// for _, client := range targetClients {
	// 	select {
	// 	case client.Send <- payload:
	// 	default:
	// 		// FIX: Do NOT modify the map (delete) inside RLock.
	// 		// Instead, just close the channel and let WritePump handle the error
	// 		// delete(clients, client)
	// 		logger.Log.Warn("[MANAGER] Client buffer full, skipping message",
	// 			zap.Uint64("uid", client.UserID),
	// 		)
	// 	}
	// }
}
