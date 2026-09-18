package consumer

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/charlesAcmen/livestream-danmaku/internal/config"
	"github.com/charlesAcmen/livestream-danmaku/internal/logger"
	"github.com/charlesAcmen/livestream-danmaku/internal/model"
	"github.com/charlesAcmen/livestream-danmaku/internal/repo"
	"go.uber.org/zap"
)

// DanmakuHandler handles Kafka messages and asynchronously flushes them to DB.
type DanmakuHandler struct {
	repo *repo.MessageRepo

	// msgChan is the pipeline between Kafka consumer and DB worker.
	// Its capacity acts as a backpressure mechanism: when it fills up,
	// ConsumeClaim blocks and slows Kafka consumption down.
	msgChan chan *model.DanmakuMessage

	// wg ensures the DB worker finishes processing before the app exits.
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
func NewDanmakuHandler(r *repo.MessageRepo, cfg config.ConsumerConfig) *DanmakuHandler {
	return &DanmakuHandler{
		repo: r,
		// Buffered channel to decouple consumption from DB writes.
		msgChan:       make(chan *model.DanmakuMessage, cfg.ChannelBuffer),
		batchSize:     cfg.BatchSize,
		flushInterval: cfg.FlushInterval,
		maxDBRetries:  cfg.MaxDBRetries,
		backoff:       cfg.Backoff,
	}
}

// Setup is run at the beginning of a new session before ConsumeClaim.
// to initialize assets or reset state
// We start the background DB worker here.
func (h *DanmakuHandler) Setup(session sarama.ConsumerGroupSession) error {
	logger.Log.Info("[KAFKA HANDLER] Consumer group session started")

	// Start the background worker that listens to the channel and flushes to DB.
	h.wg.Add(1)
	go h.dbWorker(session.Context())

	return nil
}

// Cleanup is run at the end of a session.once all ConsumeClaim goroutines have exited.
func (h *DanmakuHandler) Cleanup(sarama.ConsumerGroupSession) error {
	logger.Log.Info("[KAFKA HANDLER] Consumer group session ending, shutting down worker...")

	// Close the channel to signal the worker to finish up.
	close(h.msgChan)

	// Wait for the worker to flush remaining data and exit.
	h.wg.Wait()

	logger.Log.Info("[KAFKA HANDLER] Consumer group session ended cleanly")
	return nil
}

// ConsumeClaim reads from Kafka and pushes to the local channel.
// It runs in a separate goroutine managed by Sarama.
// This loop is now extremely fast as it involves no DB I/O.
func (h *DanmakuHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	ctx := session.Context()

	// The loop continues until the claim is closed or the context is canceled.
	for {
		select {
		// Case 1: Receive a new message from Kafka
		case msg, ok := <-claim.Messages():
			if !ok {
				// Channel closed means the session is ending (Rebalance or Shutdown).
				logger.Log.Warn("[KAFKA HANDLER] Message channel closed")
				return nil
			}

			// 1. Process and parse the message
			danmaku, err := h.parseMessage(msg)
			if err != nil {
				// Log error but don't stop consumption
				// logger.Log.Error("[KAFKA HANDLER] Parse error", zap.Error(err))
				// Mark as consumed so we don't get stuck on a bad message
				session.MarkMessage(msg, "")
				continue
			}

			// 2. Send to the async worker via channel.
			// If channel is full, this will block, providing natural backpressure
			// to slow down Kafka consumption.
			select {
			case h.msgChan <- danmaku:
				// 3. Mark message as consumed (At-Least-Once consideration below)
				// Note: In high-perf async mode, we usually mark here.
				// If the app crashes between here and DB flush, data is lost (trade-off for speed).
				// If strict reliability is required, you must wait for DB ack, which defeats async purpose.
				session.MarkMessage(msg, "")
			//Context canceled (Graceful Shutdown)
			case <-ctx.Done():
				return nil
			}

		case <-ctx.Done():
			return nil
		}
	}
}

// dbWorker is the background goroutine responsible for batching and inserting into DB.
func (h *DanmakuHandler) dbWorker(ctx context.Context) {
	defer h.wg.Done()

	// Local buffer for the worker
	// only make once for each worker
	buffer := make([]*model.DanmakuMessage, 0, h.batchSize)
	ticker := time.NewTicker(h.flushInterval)
	defer ticker.Stop()

	logger.Log.Info("[DB WORKER] Worker started")

	for {
		select {
		// Case 1: Receive message from Consumer
		case msg, ok := <-h.msgChan:
			if !ok {
				// Channel closed by Cleanup, flush remaining and exit
				h.flushBuffer(ctx, buffer)
				return
			}
			// Append message to buffer
			buffer = append(buffer, msg)
			// If buffer is full, flush to DB
			if len(buffer) >= h.batchSize {
				h.flushBuffer(ctx, buffer)
				buffer = buffer[:0] // Reset buffer
			}

		// Case 2: Time to flush
		case <-ticker.C:
			if len(buffer) > 0 {
				h.flushBuffer(ctx, buffer)
				buffer = buffer[:0]
			}

		// Case 3: Context cancelled (Safety net)
		case <-ctx.Done():
			// Try one last flush if context allows, or just log
			if len(buffer) > 0 {
				logger.Log.Warn("[DB WORKER] Context done, attempting final flush")
				h.flushBuffer(context.Background(), buffer) // Use background context to ensure flush
			}
			return
		}
	}
}

// parseMessage encapsulates the parsing logic.
func (h *DanmakuHandler) parseMessage(msg *sarama.ConsumerMessage) (*model.DanmakuMessage, error) {
	var packet model.WsPacket
	if err := json.Unmarshal(msg.Value, &packet); err != nil {
		logger.Log.Error("[KAFKA HANDLER]Failed to unmarshal WsPacket", zap.Error(err))
		return nil, err
	}

	//Filter: Only process Danmaku messages
	if packet.Type != model.TypeDanmaku {
		// Return nil without error to signal "skip this message"
		return nil, nil // Or handle specific error types
	}

	var danmaku model.DanmakuMessage
	if err := json.Unmarshal(packet.Data, &danmaku); err != nil {
		logger.Log.Error("[KAFKA HANDLER]Failed to unmarshal DanmakuMessage", zap.Error(err))
		return nil, err
	}
	return &danmaku, nil
}

// flushBuffer performs the actual DB insertion with retries.
func (h *DanmakuHandler) flushBuffer(ctx context.Context, batch []*model.DanmakuMessage) {
	if len(batch) == 0 {
		return
	}

	// Copy slice to avoid race conditions if we were reusing the same backing array in complex ways,
	// though here buffer[:0] is safe as long as insert finishes before next append.
	// For repo calls, usually safe to pass directly.
	count := len(batch)

	// Retry Logic (For transient DB failures)
	for i := 0; i < h.maxDBRetries; i++ {
		err := h.repo.CreateInBatches(batch)
		if err == nil {
			logger.Log.Info("[DB WORKER] Saved batch to MySQL", zap.Int("count", count))
			return
		}

		logger.Log.Warn("[DB WORKER] Insert failed, retrying...",
			zap.Int("attempt", i+1),
			zap.Error(err))

		// Backoff
		select {
		case <-time.After(h.backoff):
			// Continue loop
		case <-ctx.Done():
			logger.Log.Error("[DB WORKER] Context cancelled during backoff, dropping data", zap.Int("count", count))
			return
		}
	}

	logger.Log.Error("[DB WORKER] Final failure: Data dropped after retries", zap.Int("count", count))
}
