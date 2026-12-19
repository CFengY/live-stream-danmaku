package consumer

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/CFengY/livestream-danmaku/internal/config"
	"github.com/CFengY/livestream-danmaku/internal/model"
	"github.com/IBM/sarama"
)

type stubWriter struct {
	mu       sync.Mutex
	batches  [][]*model.DanmakuMessage
	received []*model.DanmakuMessage
}

func (w *stubWriter) CreateInBatches(msgs []*model.DanmakuMessage) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	copied := make([]*model.DanmakuMessage, len(msgs))
	copy(copied, msgs)
	w.batches = append(w.batches, copied)
	w.received = append(w.received, copied...)
	return nil
}

type fakeSession struct {
	ctx    context.Context
	marked int
}

func (s *fakeSession) Claims() map[string][]int32                         { return nil }
func (s *fakeSession) MemberID() string                                   { return "m1" }
func (s *fakeSession) GenerationID() int32                                { return 1 }
func (s *fakeSession) MarkOffset(string, int32, int64, string)            {}
func (s *fakeSession) Commit()                                            {}
func (s *fakeSession) ResetOffset(string, int32, int64, string)           {}
func (s *fakeSession) MarkMessage(*sarama.ConsumerMessage, string)        { s.marked++ }
func (s *fakeSession) Context() context.Context                           { return s.ctx }

type fakeClaim struct {
	msgs chan *sarama.ConsumerMessage
}

func (c *fakeClaim) Topic() string                            { return "danmaku_save_topic" }
func (c *fakeClaim) Partition() int32                         { return 0 }
func (c *fakeClaim) InitialOffset() int64                     { return 0 }
func (c *fakeClaim) HighWaterMarkOffset() int64               { return 0 }
func (c *fakeClaim) Messages() <-chan *sarama.ConsumerMessage { return c.msgs }

func mustPacket(t *testing.T, pktType int, data any) *sarama.ConsumerMessage {
	t.Helper()
	rawData, err := json.Marshal(data)
	if err != nil {
		t.Fatalf("marshal data: %v", err)
	}
	rawPkt, err := json.Marshal(model.WsPacket{Type: pktType, RoomID: "1001", Data: rawData})
	if err != nil {
		t.Fatalf("marshal packet: %v", err)
	}
	return &sarama.ConsumerMessage{Value: rawPkt}
}

func TestDanmakuHandler_RebalanceAndSkipNonDanmaku(t *testing.T) {
	writer := &stubWriter{}
	h := NewDanmakuHandler(writer, config.ConsumerConfig{
		BatchSize:     10,
		FlushInterval: 50 * time.Millisecond,
		MaxDBRetries:  1,
		Backoff:       10 * time.Millisecond,
		ChannelBuffer: 16,
	})

	// 模拟连续两轮 ConsumerGroup Rebalance（Setup -> ConsumeClaim -> Cleanup）
	for round, text := range []string{"round-1", "round-2"} {
		sess := &fakeSession{ctx: context.Background()}
		if err := h.Setup(sess); err != nil {
			t.Fatalf("round %d Setup: %v", round, err)
		}

		claim := &fakeClaim{msgs: make(chan *sarama.ConsumerMessage, 4)}
		// 1) 非弹幕消息（TypeStats）：应跳过且绝不写入 nil
		claim.msgs <- mustPacket(t, model.TypeStats, model.StatsData{Online: 10, Likes: 2})
		// 2) 非法 JSON：应跳过
		claim.msgs <- &sarama.ConsumerMessage{Value: []byte("not-json")}
		// 3) 正常弹幕
		claim.msgs <- mustPacket(t, model.TypeDanmaku, model.DanmakuMessage{
			RoomID:  "1001",
			UserID:  uint64(round + 1),
			Content: text,
		})
		close(claim.msgs)

		if err := h.ConsumeClaim(sess, claim); err != nil {
			t.Fatalf("round %d ConsumeClaim: %v", round, err)
		}
		if err := h.Cleanup(sess); err != nil {
			t.Fatalf("round %d Cleanup: %v", round, err)
		}
		if sess.marked != 3 {
			t.Fatalf("round %d expected 3 marked messages, got %d", round, sess.marked)
		}
	}

	if len(writer.received) != 2 {
		t.Fatalf("expected 2 persisted danmaku messages, got %d", len(writer.received))
	}
	for i, msg := range writer.received {
		if msg == nil {
			t.Fatalf("message %d is nil", i)
		}
	}
	if writer.received[0].Content != "round-1" || writer.received[1].Content != "round-2" {
		t.Fatalf("unexpected contents: %+v", writer.received)
	}
}
