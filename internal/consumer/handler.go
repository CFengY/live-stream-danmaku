package consumer

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/CFengY/livestream-danmaku/internal/config"
	"github.com/CFengY/livestream-danmaku/internal/logger"
	"github.com/CFengY/livestream-danmaku/internal/model"
	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

// MessageBatchWriter abstracts batch persistence for DanmakuHandler.
type MessageBatchWriter interface {
	CreateInBatches(msgs []*model.DanmakuMessage) error
}

// DanmakuHandler handles Kafka messages and asynchronously flushes them to DB.
type DanmakuHandler struct {
	repo MessageBatchWriter

	// msgChan is created fresh per consumer group session in Setup and closed in Cleanup,
	// so Kafka rebalances never send to or close an already-closed channel.
	msgChan       chan *model.DanmakuMessage
	channelBuffer int

	// wg ensures the DB worker finishes processing before Cleanup returns.
	wg sync.WaitGroup

	// 以下参数来自 config.ConsumerConfig，构造时写入，运行期只读。
	batchSize     int
	flushInterval time.Duration
	maxDBRetries  int
	backoff       time.Duration
}

// NewDanmakuHandler creates a new handler instance.
//
// 参数：r：弹幕落盘仓储；cfg：批量大小、刷盘间隔、重试次数与队列缓冲长度。
// 返回：*DanmakuHandler：尚未启动 DB worker 的处理器，worker 在 Setup 中随会话启动。
func NewDanmakuHandler(r MessageBatchWriter, cfg config.ConsumerConfig) *DanmakuHandler {
	buf := cfg.ChannelBuffer
	if buf <= 0 {
		buf = 1
	}
	batch := cfg.BatchSize
	if batch <= 0 {
		batch = 1
	}
	flush := cfg.FlushInterval
	if flush <= 0 {
		flush = time.Second
	}
	retries := cfg.MaxDBRetries
	if retries <= 0 {
		retries = 1
	}
	return &DanmakuHandler{
		repo:          r,
		channelBuffer: buf,
		batchSize:     batch,
		flushInterval: flush,
		maxDBRetries:  retries,
		backoff:       cfg.Backoff,
	}
}

// Setup is run at the beginning of a new session before ConsumeClaim.
// We allocate a fresh session channel and start the background DB worker here.
func (h *DanmakuHandler) Setup(session sarama.ConsumerGroupSession) error {
	if logger.Log != nil {
		logger.Log.Info("[KAFKA HANDLER] Consumer group session started")
	}

	ch := make(chan *model.DanmakuMessage, h.channelBuffer)
	h.msgChan = ch

	h.wg.Add(1)
	go h.dbWorker(ch)

	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited.
func (h *DanmakuHandler) Cleanup(sarama.ConsumerGroupSession) error {
	if logger.Log != nil {
		logger.Log.Info("[KAFKA HANDLER] Consumer group session ending, shutting down worker...")
	}

	if h.msgChan != nil {
		close(h.msgChan)
		h.msgChan = nil
	}

	h.wg.Wait()

	if logger.Log != nil {
		logger.Log.Info("[KAFKA HANDLER] Consumer group session ended cleanly")
	}
	return nil
}

// ConsumeClaim reads from Kafka and pushes to the local channel.
// It runs in a separate goroutine managed by Sarama.
// This loop is now extremely fast as it involves no DB I/O.
func (h *DanmakuHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	ctx := session.Context()
	ch := h.msgChan

	// The loop continues until the claim is closed or the context is canceled.
	for {
		select {
		// Case 1: Receive a new message from Kafka
		case msg, ok := <-claim.Messages():
			if !ok {
				if logger.Log != nil {
					logger.Log.Warn("[KAFKA HANDLER] Message channel closed")
				}
				return nil
			}

			// 1. Process and parse the message
			danmaku, err := h.parseMessage(msg)
			if err != nil || danmaku == nil {
				// Skip malformed or non-danmaku packets so nil never enters DB batching.
				session.MarkMessage(msg, "")
				continue
			}

			// 2. Send to the async worker via channel.
			// If channel is full, this will block, providing natural backpressure
			// to slow down Kafka consumption.
			select {
			case ch <- danmaku:
				session.MarkMessage(msg, "")
			case <-ctx.Done():
				return nil
			}

		case <-ctx.Done():
			return nil
		}
	}
}

// dbWorker drains msgChan until Cleanup closes it, batching and inserting into DB.
func (h *DanmakuHandler) dbWorker(msgChan <-chan *model.DanmakuMessage) {
	defer h.wg.Done()

	buffer := make([]*model.DanmakuMessage, 0, h.batchSize)
	ticker := time.NewTicker(h.flushInterval)
	defer ticker.Stop()

	if logger.Log != nil {
		logger.Log.Info("[DB WORKER] Worker started")
	}

	for {
		select {
		case msg, ok := <-msgChan:
			if !ok {
				h.flushBuffer(context.Background(), buffer)
				return
			}
			if msg == nil {
				continue
			}
			buffer = append(buffer, msg)
			if len(buffer) >= h.batchSize {
				h.flushBuffer(context.Background(), buffer)
				buffer = buffer[:0]
			}

		case <-ticker.C:
			if len(buffer) > 0 {
				h.flushBuffer(context.Background(), buffer)
				buffer = buffer[:0]
			}
		}
	}
}

// parseMessage encapsulates the parsing logic.
func (h *DanmakuHandler) parseMessage(msg *sarama.ConsumerMessage) (*model.DanmakuMessage, error) {
	var packet model.WsPacket
	if err := json.Unmarshal(msg.Value, &packet); err != nil {
		if logger.Log != nil {
			logger.Log.Error("[KAFKA HANDLER]Failed to unmarshal WsPacket", zap.Error(err))
		}
		return nil, err
	}

	// Filter: Only process Danmaku messages
	if packet.Type != model.TypeDanmaku {
		return nil, nil
	}

	var danmaku model.DanmakuMessage
	if err := json.Unmarshal(packet.Data, &danmaku); err != nil {
		if logger.Log != nil {
			logger.Log.Error("[KAFKA HANDLER]Failed to unmarshal DanmakuMessage", zap.Error(err))
		}
		return nil, err
	}
	return &danmaku, nil
}

// flushBuffer performs the actual DB insertion with retries.
func (h *DanmakuHandler) flushBuffer(ctx context.Context, batch []*model.DanmakuMessage) {
	if len(batch) == 0 {
		return
	}

	count := len(batch)

	// Retry Logic (For transient DB failures)
	for i := 0; i < h.maxDBRetries; i++ {
		err := h.repo.CreateInBatches(batch)
		if err == nil {
			if logger.Log != nil {
				logger.Log.Info("[DB WORKER] Saved batch to MySQL", zap.Int("count", count))
			}
			return
		}

		if logger.Log != nil {
			logger.Log.Warn("[DB WORKER] Insert failed, retrying...",
				zap.Int("attempt", i+1),
				zap.Error(err))
		}

		select {
		case <-time.After(h.backoff):
		case <-ctx.Done():
			if logger.Log != nil {
				logger.Log.Error("[DB WORKER] Context cancelled during backoff, dropping data", zap.Int("count", count))
			}
			return
		}
	}

	if logger.Log != nil {
		logger.Log.Error("[DB WORKER] Final failure: Data dropped after retries", zap.Int("count", count))
	}
}
