package ws

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/charlesAcmen/livestream-danmaku/internal/auth"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

// sessionTestClient 创建一对真实 WebSocket 连接，供断连测试使用。
// 参数：t 是测试上下文。
// 返回：*Client 是服务器侧连接；所有网络资源由测试清理函数释放。
func sessionTestClient(t *testing.T) *Client {
	t.Helper()
	accepted := make(chan *Client, 1)
	// 匿名 HTTP 处理器升级连接；w 是响应器，r 是请求，无返回值。
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		// 发送队列长度与改造前 SendChanSize 的默认值保持一致。
		accepted <- NewClient(7, "alice", "room", conn, 4096)
	}))
	t.Cleanup(server.Close)
	peer, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	// 匿名清理函数关闭对端连接；无参数或返回值。
	t.Cleanup(func() { peer.Close() })
	select {
	case client := <-accepted:
		t.Cleanup(client.Close)
		return client
	case <-time.After(time.Second):
		t.Fatal("upgrade did not finish")
		return nil
	}
}

// TestSessionsRevocation 验证跨实例踢下线、同 token 多连接、握手竞态、通知漏收补查和关闭清理。
// 参数：t 是测试上下文。
// 返回：无；通过断言报告结果，不连接真实业务 Redis。
func TestSessionsRevocation(t *testing.T) {
	server := miniredis.RunT(t)
	r1 := redis.NewClient(&redis.Options{Addr: server.Addr(), ContextTimeoutEnabled: true})
	r2 := redis.NewClient(&redis.Options{Addr: server.Addr(), ContextTimeoutEnabled: true})
	defer r1.Close()
	defer r2.Close()
	b1, b2 := auth.NewRedisBlacklist(r1), auth.NewRedisBlacklist(r2)
	s1, s2 := NewSessions(r1, b1), NewSessions(r2, b2)
	ctx := context.Background()
	if err := s1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	defer s2.Close()
	if err := s1.Start(ctx); err == nil {
		t.Fatal("double start accepted")
	}
	identity := &auth.Identity{UserID: 7, JTI: "shared-login", ExpiresAt: time.Now().Add(time.Hour)}
	other := &auth.Identity{UserID: 7, JTI: "other-login", ExpiresAt: identity.ExpiresAt}
	clients := []*Client{sessionTestClient(t), sessionTestClient(t), sessionTestClient(t)}
	for i, client := range clients {
		sessions := s1
		if i == 2 {
			sessions = s2
		}
		if err := sessions.Track(ctx, identity, client); err != nil {
			t.Fatal(err)
		}
	}
	survivor := sessionTestClient(t)
	if err := s2.Track(ctx, other, survivor); err != nil {
		t.Fatal(err)
	}
	if err := b1.Revoke(ctx, identity.JTI, identity.ExpiresAt); err != nil {
		t.Fatal(err)
	}
	for _, client := range clients {
		select {
		case <-client.done:
		case <-time.After(time.Second):
			t.Fatal("cross-instance notification did not close connection")
		}
	}
	select {
	case <-survivor.done:
		t.Fatal("another login was closed")
	default:
	}
	// 模拟初次 HTTP 鉴权后发生注销：Track 必须在登记后复查持久化标记。
	late := sessionTestClient(t)
	if err := s2.Track(ctx, identity, late); err == nil {
		t.Fatal("revocation during handshake was missed")
	}
	select {
	case <-late.done:
	default:
		t.Fatal("rejected connection not closed")
	}
	// 直接写标记但不发布通知，模拟订阅断线漏收；后台补查仍须踢下线。
	if err := r1.Set(ctx, "auth:jwt:blacklist:"+other.JTI, "1", time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-survivor.done:
	case <-time.After(5 * time.Second):
		t.Fatal("missed notification not reconciled")
	}
	// 已到期 JWT 不应因黑名单键到期删除而继续保持连接。
	expiring := sessionTestClient(t)
	exp := &auth.Identity{UserID: 7, JTI: "expires", ExpiresAt: time.Now().Add(time.Hour)}
	if err := s1.Track(ctx, exp, expiring); err != nil {
		t.Fatal(err)
	}
	s1.mu.Lock()
	s1.expires[exp.JTI] = time.Now().Add(-time.Second)
	s1.mu.Unlock()
	s1.reconcile(ctx)
	select {
	case <-expiring.done:
	default:
		t.Fatal("expired connection retained")
	}
	faultClient := sessionTestClient(t)
	if err := s1.Track(ctx, &auth.Identity{UserID: 7, JTI: "fault", ExpiresAt: identity.ExpiresAt}, faultClient); err != nil {
		t.Fatal(err)
	}
	server.SetError("ERR injected outage")
	s1.reconcile(ctx)
	select {
	case <-faultClient.done:
	default:
		t.Fatal("Redis failure did not close active connection")
	}
	server.SetError("")
	s1.Close()
	closedClient := sessionTestClient(t)
	if err := s1.Track(ctx, other, closedClient); err == nil {
		t.Fatal("closed registry accepted connection")
	}
}
