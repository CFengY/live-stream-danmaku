package ws

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/CFengY/livestream-danmaku/internal/model"
	"github.com/gorilla/websocket"
)

// newTestPair 建一对真实的 WebSocket 连接，返回服务端侧客户端与对端连接。
//
// 参数：t：测试上下文；sendChanSize：服务端侧发送队列长度。
// 返回：*Client：服务端侧客户端，尚未启动 WritePump；*websocket.Conn：对端。
func newTestPair(t *testing.T, sendChanSize int) (*Client, *websocket.Conn) {
	t.Helper()
	accepted := make(chan *Client, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		accepted <- NewClient(1, "alice", "room", conn, sendChanSize)
	}))
	t.Cleanup(server.Close)

	peer, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { peer.Close() })

	select {
	case client := <-accepted:
		t.Cleanup(client.Close)
		return client, peer
	case <-time.After(time.Second):
		t.Fatal("upgrade did not finish")
		return nil, nil
	}
}

func TestWritePumpBatchesBacklog(t *testing.T) {
	client, peer := newTestPair(t, 64)
	client.writeBatchMax = 8

	// 先把队列塞满再启动 WritePump，制造确定的积压：
	// 第一次取出 1 条后，collectBatch 会立刻把剩下的全部并进同一批。
	const queued = 8
	for i := 0; i < queued; i++ {
		client.Send <- []byte(fmt.Sprintf(`{"type":101,"seq":%d}`, i))
	}
	go client.WritePump()

	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, frame, err := peer.ReadMessage()
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}

	lines := strings.Split(string(frame), "\n")
	if len(lines) != queued {
		t.Fatalf("一帧里收到 %d 条，期望 %d 条（写合并没生效）", len(lines), queued)
	}
	for i, line := range lines {
		var packet struct {
			Seq int `json:"seq"`
		}
		if err := json.Unmarshal([]byte(line), &packet); err != nil {
			t.Fatalf("第 %d 条解析失败: %v", i, err)
		}
		if packet.Seq != i {
			t.Fatalf("第 %d 条的顺序是 %d，写合并打乱了顺序", i, packet.Seq)
		}
	}
}

func TestWritePumpSendsSingleMessageWithoutDelay(t *testing.T) {
	client, peer := newTestPair(t, 64)
	client.writeBatchMax = 64
	go client.WritePump()

	// 队列里只有一条时必须立刻发出去，不能为了凑批而等待。
	client.Send <- []byte(`{"type":101,"seq":42}`)

	if err := peer.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	_, frame, err := peer.ReadMessage()
	if err != nil {
		t.Fatalf("单条弹幕没有立刻发出: %v", err)
	}
	if strings.Contains(string(frame), "\n") {
		t.Fatalf("单条不应该带分隔符: %q", frame)
	}
}

// TestFrameDelimiterIsSafe 验证用裸换行作分隔符的前提：
// encoding/json 会把字符串里的换行转义，正文不可能把帧切坏。
func TestFrameDelimiterIsSafe(t *testing.T) {
	// 正文里塞进换行和分隔符本身
	payload, err := json.Marshal(model.WsPacket{
		Type:   model.TypeDanmaku,
		RoomID: "room_a\nb",
		Data:   json.RawMessage(`{"content":"第一行\n第二行"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(payload), "\n") {
		t.Fatalf("序列化结果里出现了裸换行，分隔符前提不成立: %q", payload)
	}

	// 两条这样的弹幕拼成一帧后，按换行切分必须仍然得到两条
	frame := string(payload) + "\n" + string(payload)
	lines := strings.Split(frame, "\n")
	if len(lines) != 2 {
		t.Fatalf("切出 %d 条，期望 2 条", len(lines))
	}
	var decoded model.WsPacket
	if err := json.Unmarshal([]byte(lines[0]), &decoded); err != nil {
		t.Fatalf("切分后的第一条解析失败: %v", err)
	}
	if decoded.RoomID != "room_a\nb" {
		t.Fatalf("正文被破坏，room_id = %q", decoded.RoomID)
	}
}

// TestSlowClientIsDisconnected 验证连续被跳过足够多次的连接会被断开，
// 而不是永远留在房间列表里参与每条广播的遍历。
func TestSlowClientIsDisconnected(t *testing.T) {
	client, _ := newTestPair(t, 1)
	manager := &Manager{}

	// 队列容量为 1，先占满，后续每次 safeSend 都会走丢弃分支
	client.Send <- []byte(`{"type":101}`)

	for i := 0; i < maxConsecutiveDrops; i++ {
		manager.safeSend(client, []byte(`{"type":101}`))
	}
	if manager.dropCount.Load() == 0 {
		t.Fatal("丢弃没有被计数")
	}

	select {
	case <-client.done:
	default:
		t.Fatalf("连续丢弃 %d 次后连接仍未被断开", maxConsecutiveDrops)
	}
}
