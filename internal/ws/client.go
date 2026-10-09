package ws

import (
	"encoding/json"
	"sync"
	"sync/atomic"

	"github.com/CFengY/livestream-danmaku/internal/logger"
	"github.com/CFengY/livestream-danmaku/internal/model" //database structures
	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// frameDelimiter 是合并写出的多条弹幕之间的分隔符。
//
// 一个客户端要发的多条弹幕会被合并进同一帧，用裸换行分隔。encoding/json
// 会把字符串里的换行转义成 \n，所以序列化结果里不可能出现裸换行，拿它作
// 分隔符是安全的。接收方按 \n 切开逐条解析即可——只有一条时就是普通 JSON，
// 因此老客户端不会因为这次改动直接坏掉。
var frameDelimiter = []byte{'\n'}

// maxConsecutiveDrops 是判定"慢客户端"的阈值：连续被跳过这么多次就断开。
//
// 房间速率 300 条/秒时约等于连续 7 秒一条都没能写出去。这种连接已经彻底跟不上了，
// 继续留在房间列表里只会让它一直参与每一条广播的遍历。
const maxConsecutiveDrops = 2000

type Client struct {
	UserID   uint64 // client id
	Username string
	RoomID   string

	Socket *websocket.Conn // the websocket connection that the server holds for each client
	Send   chan []byte     // a channel to send messages to the client

	// 以下两个字段只被 WritePump 读写，不需要加锁。
	// writeBatchMax 由 Manager.NewClient 在启动 WritePump 之前写入。
	batchBuf      [][]byte
	writeBatchMax int

	// drops 是连续被 safeSend 跳过的次数，成功入队一次就清零。
	// 广播 worker 会并发访问，所以用原子操作。
	drops atomic.Uint32

	// done is used to signal the goroutines to stop
	done chan struct{}
	// once ensures that the Close operations are only performed once
	once sync.Once
}

// NewClient 构造一个待注册的 WebSocket 客户端。
//
// 参数：uid：认证用户 ID；name：用户名；room：房间号；conn：已升级的连接；
// sendChanSize：发送队列缓冲长度，写满时该连接会被跳过而非阻塞广播 worker。
// 返回：*Client：尚未注册到 Manager 的客户端。
func NewClient(uid uint64, name, room string, conn *websocket.Conn, sendChanSize int) *Client {
	return &Client{
		UserID:   uid,
		Username: name,
		RoomID:   room,
		Socket:   conn,
		Send:     make(chan []byte, sendChanSize),
		done:     make(chan struct{}),
	}
}

// ReadPump: clients read from websocket to receive message, then send to manager to broadcast
func (c *Client) ReadPump(manager *Manager) {
	defer func() {
		// if read failed (client disconnected), unregister the client
		manager.Unregister <- c
		c.Socket.Close()
	}()

	for {
		// 1. read message from WebSocket
		_, messageBytes, err := c.Socket.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err,
				websocket.CloseGoingAway,         // 1001: browser navigation leave/refreshing
				websocket.CloseAbnormalClosure) { //1006:connection closed abnormally
				//log when error does not belong to reasons mentioned above
				logger.Log.Error("[CLIENT] Read error",
					zap.Uint64("uid", c.UserID),
					zap.Error(err),
				)
			}
			break // if read error, break the loop
		}

		// 2. Parse the Envelope (WsPacket)
		var packet model.WsPacket
		if err := json.Unmarshal(messageBytes, &packet); err != nil {
			logger.Log.Error("[CLIENT]Invalid JSON format", zap.Uint64("uid", c.UserID))
			continue
		}

		// 3. Dispatch to Handler
		// We pass 'manager' because handlers need to Broadcast or AddLike.
		Dispatch(c, manager, packet.Type, packet.Data)
	}
}

// WritePump 把 Send 队列里的弹幕写进 WebSocket。
//
// 每次唤醒会尽量把已经排队的弹幕合并进同一帧再写。一条一次写的话，
// 5000 连接 × 300 条/秒 = 每秒 150 万次 write 系统调用；合并之后降到几万次。
// 合并不引入额外延迟：队列空了立刻发，只有确实积压时才攒批。
func (c *Client) WritePump() {
	defer func() {
		c.Socket.Close()
	}()

	for {
		select {
		// get message from Send channel
		// Note: 'message' here is already a JSON string coming from Redis/Manager.
		case message, ok := <-c.Send:
			if !ok {
				// channel is closed
				// Manager closed the channel (though in our new logic, manager shouldn't)
				c.Socket.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			if err := c.flush(c.collectBatch(message)); err != nil {
				logger.Log.Warn("[CLIENT] Write error",
					zap.Uint64("uid", c.UserID), zap.Error(err))
				return
			}
		case <-c.done:
			// Signal received to stop this goroutine
			return
		}
	}
}

// collectBatch 把 Send 里已经排队的弹幕尽量并进同一批。
//
// 参数：first：已经取出的第一条弹幕。
// 返回：[][]byte：本批要写出的弹幕，至少包含 first；返回值同时留作下次复用的底层数组。
//
// 只用非阻塞读取：队列空就立刻返回，所以消息不多时是一来就走，不会为了凑批
// 而人为增加延迟；只有真的积压时才会攒到 writeBatchMax 条。
func (c *Client) collectBatch(first []byte) (batch [][]byte) {
	defer func() { c.batchBuf = batch }()

	limit := c.writeBatchMax
	if limit < 1 {
		limit = 1
	}

	batch = append(c.batchBuf[:0], first)
	for len(batch) < limit {
		select {
		case next := <-c.Send:
			batch = append(batch, next)
		default:
			return batch
		}
	}
	return batch
}

// flush 把一批弹幕写成帧，多条之间用换行分隔。
//
// 参数：batch：本批弹幕，至少一条。
// 返回：error：写入或提交帧失败时的错误；出错时调用方会关闭这条连接。
func (c *Client) flush(batch [][]byte) error {
	if len(batch) == 1 {
		// 单条走 WriteMessage，省掉 NextWriter 的一次封装
		return c.Socket.WriteMessage(websocket.TextMessage, batch[0])
	}

	w, err := c.Socket.NextWriter(websocket.TextMessage)
	if err != nil {
		return err
	}
	for i, payload := range batch {
		if i > 0 {
			if _, err := w.Write(frameDelimiter); err != nil {
				return err
			}
		}
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	// 前面几次 Write 只是写进缓冲，Close 才把整帧提交到 socket
	return w.Close()
}

// markSent 在成功入队后清零连续丢弃计数。
//
// 参数：接收者 c 是目标客户端。
// 返回：无；计数本来就是 0 时不做写操作，避免无谓的原子写。
func (c *Client) markSent() {
	if c.drops.Load() != 0 {
		c.drops.Store(0)
	}
}

// markDropped 累加连续丢弃次数。
//
// 参数：接收者 c 是目标客户端。
// 返回：bool：达到阈值时为 true，表示这条连接已经跟不上，调用方应断开它。
func (c *Client) markDropped() bool {
	return c.drops.Add(1) >= maxConsecutiveDrops
}

// Close gracefully closes the client connection and signals goroutines to exit.
// It is idempotent thanks to sync.Once.
func (c *Client) Close() {
	c.once.Do(func() {
		// 1. Close the done channel to signal WritePump and other observers
		close(c.done)
		// 2. Close the physical connection
		c.Socket.Close()
		// Note: We DO NOT close c.Send here to prevent panic in workers
		// logger.Log.Info("[CLIENT] Connection closed safely", zap.Uint64("uid", c.UserID))
	})
}
