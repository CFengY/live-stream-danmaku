package api

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/CFengY/livestream-danmaku/internal/auth"
	"github.com/CFengY/livestream-danmaku/internal/logger"
	"github.com/CFengY/livestream-danmaku/internal/model"
	"github.com/CFengY/livestream-danmaku/internal/repo"
	"github.com/CFengY/livestream-danmaku/internal/service"
	"github.com/CFengY/livestream-danmaku/internal/ws"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"
)

type memoryUsers struct{ user *model.User }

// Create 模拟创建用户，用于认证测试，不访问真实数据库。
//
// 参数：接收者 m：只保存一个用户的内存测试替身；_：为满足接口保留但不使用的 context.Context；u：待保存的用户指针。
// 返回：error：已有用户时返回 repo.ErrUsernameTaken；否则将 u.ID 设为 7 并保存，返回 nil。
func (m *memoryUsers) Create(_ context.Context, u *model.User) error {
	if m.user != nil {
		return repo.ErrUsernameTaken
	}
	u.ID = 7
	m.user = u
	return nil
}

// FindByUsername 在内存测试替身中按用户名查找用户。
//
// 参数：接收者 m：内存用户存储；_：未使用的上下文；name：需要匹配的用户名。
// 返回：*model.User：匹配的用户；error：匹配失败时为 gorm.ErrRecordNotFound，此时用户为 nil。
func (m *memoryUsers) FindByUsername(_ context.Context, name string) (*model.User, error) {
	if m.user != nil && m.user.Username == name {
		return m.user, nil
	}
	return nil, gorm.ErrRecordNotFound
}

// FindByID 在内存测试替身中按用户 ID 查找用户。
//
// 参数：接收者 m：内存用户存储；_：未使用的上下文；id：需要匹配的用户主键。
// 返回：*model.User：匹配的用户；error：匹配失败时为 gorm.ErrRecordNotFound，此时用户为 nil。
func (m *memoryUsers) FindByID(_ context.Context, id uint64) (*model.User, error) {
	if m.user != nil && m.user.ID == id {
		return m.user, nil
	}
	return nil, gorm.ErrRecordNotFound
}

// TestAuthenticationFlow 测试注册、登录、密码哈希、请求鉴权及 WebSocket 身份防冒用的完整流程。
//
// 参数：t：Go 测试框架提供的测试上下文，用于报告断言失败和终止当前测试。
// 返回：无返回值；通过 t 报告测试结果，使用内存用户存储及本地临时 HTTP 服务。
func TestAuthenticationFlow(t *testing.T) {
	gin.SetMode(gin.TestMode)
	logger.InitLogger("dev")
	users := &memoryUsers{}
	tokens, _ := auth.NewTokens(strings.Repeat("s", 32))
	redisServer := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{Addr: redisServer.Addr(), MaxRetries: -1, DialTimeout: 100 * time.Millisecond, ReadTimeout: 100 * time.Millisecond, WriteTimeout: 100 * time.Millisecond, ContextTimeoutEnabled: true})
	defer redisClient.Close()
	h := NewAuthHandler(service.NewAuthService(users), tokens, auth.NewRedisBlacklist(redisClient))
	r := gin.New()
	r.POST("/register", h.Register)
	r.POST("/login", h.Login)
	r.POST("/logout", h.Logout)
	r.GET("/me", h.RequireAuth(), h.Me)
	manager := &ws.Manager{Register: make(chan *ws.Client, 1), Unregister: make(chan *ws.Client, 1)}
	sessions := ws.NewSessions(redisClient, auth.NewRedisBlacklist(redisClient))
	if err := sessions.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer sessions.Close()
	r.GET("/ws", h.RequireAuth(), NewChatHandler(nil, manager, sessions).ConnectWebSocket)
	// request 测试辅助函数通过内存路由执行 HTTP 请求，无需启动网络监听。
	// 参数 method 为 HTTP 方法，path 为路径，body 为 JSON 请求体，token 为可选 JWT。
	// 返回 *httptest.ResponseRecorder，供断言检查状态码、响应头和响应体。
	request := func(method, path, body, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		return w
	}
	credentials := `{"username":"Alice","password":"password123"}`
	w := request("POST", "/register", credentials, "")
	if w.Code != 201 {
		t.Fatalf("registration: %d %s", w.Code, w.Body)
	}
	if users.user.Username != "alice" || bcrypt.CompareHashAndPassword([]byte(users.user.PasswordHash), []byte("password123")) != nil {
		t.Fatal("password or normalization incorrect")
	}
	if strings.Contains(w.Body.String(), "password") || strings.Contains(w.Body.String(), users.user.PasswordHash) {
		t.Fatal("password hash leaked")
	}
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{"/register", credentials, 409},
		{"/register", `{"username":"ab","password":"short"}`, 400},
		{"/register", `{"username":"alice","password":"` + strings.Repeat("a", 73) + `"}`, 400},
		{"/register", `{`, 400},
		{"/login", `{"username":"alice","password":"wrongpassword"}`, 401},
		{"/login", `{"username":"unknown","password":"password123"}`, 401},
	} {
		if got := request("POST", tc.path, tc.body, ""); got.Code != tc.status {
			t.Fatalf("%s: got %d want %d", tc.path, got.Code, tc.status)
		}
	}
	w = request("POST", "/login", credentials, "")
	if w.Code != 200 {
		t.Fatalf("login: %d", w.Code)
	}
	var login struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &login); err != nil || login.AccessToken == "" {
		t.Fatal("missing token")
	}
	for _, path := range []string{"/me", "/logout", "/ws?room=1001&uid=999&name=admin"} {
		for _, token := range []string{"", "invalid"} {
			method := "GET"
			if path == "/logout" {
				method = "POST"
			}
			if got := request(method, path, "", token); got.Code != 401 {
				t.Fatalf("unprotected %s: %d", path, got.Code)
			}
		}
	}
	if got := request("GET", "/me", "", login.AccessToken); got.Code != 200 || strings.Contains(got.Body.String(), "PasswordHash") {
		t.Fatal("me failed")
	}
	if got := request("GET", "/ws", "", login.AccessToken); got.Code != 400 {
		t.Fatal("missing room accepted")
	}
	server := httptest.NewServer(r)
	defer server.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/ws?room=1001&uid=999&name=admin", http.Header{"Authorization": []string{"Bearer " + login.AccessToken}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	select {
	case client := <-manager.Register:
		if client.UserID != 7 || client.Username != "alice" {
			t.Fatal("query spoofed identity")
		}
		// 同账号的另一张 token 保持有效；重复注销当前 token 仍然成功。
		secondToken, err := tokens.Issue(7)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			if got := request("POST", "/logout", "", login.AccessToken); got.Code != 204 {
				t.Fatalf("logout: %d %s", got.Code, got.Body)
			}
		}
		for _, path := range []string{"/me", "/ws?room=1001"} {
			if got := request("GET", path, "", login.AccessToken); got.Code != 401 {
				t.Fatalf("revoked token accepted at %s: %d", path, got.Code)
			}
		}
		if got := request("GET", "/me", "", secondToken); got.Code != 200 {
			t.Fatal("logout revoked another login")
		}
		// 注销应通知当前实例关闭已建立的连接，而非仅拒绝下一次握手。
		if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := conn.ReadMessage(); err == nil {
			t.Fatal("revoked connection remained open")
		} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			t.Fatal("logout did not disconnect connection")
		}
		// 模拟另一实例：独立 Redis 客户端和鉴权处理器读取同一撤销记录。
		otherRedis := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
		defer otherRedis.Close()
		otherHandler := NewAuthHandler(h.service, tokens, auth.NewRedisBlacklist(otherRedis))
		otherRouter := gin.New()
		otherRouter.GET("/me", otherHandler.RequireAuth(), otherHandler.Me)
		otherRequest := httptest.NewRequest("GET", "/me", nil)
		otherRequest.Header.Set("Authorization", "Bearer "+login.AccessToken)
		otherResponse := httptest.NewRecorder()
		otherRouter.ServeHTTP(otherResponse, otherRequest)
		if otherResponse.Code != 401 {
			t.Fatal("revocation not visible across instances")
		}
		// 后面的用户删除与 Redis 故障断言使用尚未撤销的 token。
		login.AccessToken = secondToken
		client.Close()
	case <-time.After(time.Second):
		t.Fatal("client not registered")
	}
	select {
	case <-manager.Unregister:
	case <-time.After(time.Second):
		t.Fatal("client not unregistered")
	}
	savedUser := users.user
	users.user = nil
	if got := request("GET", "/me", "", login.AccessToken); got.Code != 401 {
		t.Fatal("deleted user accepted")
	}
	users.user = savedUser
	redisServer.Close()
	for _, tc := range []struct{ method, path string }{{"GET", "/me"}, {"GET", "/ws?room=1001"}, {"POST", "/logout"}} {
		if got := request(tc.method, tc.path, "", login.AccessToken); got.Code != 503 {
			t.Fatalf("Redis outage must fail closed at %s: %d", tc.path, got.Code)
		}
		if got := request(tc.method, tc.path, "", "invalid"); got.Code != 401 {
			t.Fatal("signature must be verified before Redis access")
		}
	}
}

// TestWebSocketSubprotocolToken 验证浏览器场景下的替代鉴权路径。
//
// 浏览器原生 WebSocket API 无法设置 Authorization 头，因此前端改用
// Sec-WebSocket-Protocol 携带 JWT。这里确认握手能完成、服务端回显协议名
// （不回显浏览器会主动断开），并且无效 token 依然被拒。
//
// 参数：t：Go 测试框架提供的测试上下文。
// 返回：无返回值；通过 t 报告测试结果，使用内存用户存储和 miniredis。
func TestWebSocketSubprotocolToken(t *testing.T) {
	gin.SetMode(gin.TestMode)
	logger.InitLogger("dev")

	tokens, _ := auth.NewTokens(strings.Repeat("s", 32))
	redisServer := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{
		Addr: redisServer.Addr(), MaxRetries: -1, ContextTimeoutEnabled: true,
	})
	defer redisClient.Close()

	users := &memoryUsers{user: &model.User{ID: 7, Username: "alice"}}
	h := NewAuthHandler(service.NewAuthService(users), tokens, auth.NewRedisBlacklist(redisClient))
	manager := &ws.Manager{Register: make(chan *ws.Client, 1), Unregister: make(chan *ws.Client, 1)}
	sessions := ws.NewSessions(redisClient, auth.NewRedisBlacklist(redisClient))
	if err := sessions.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer sessions.Close()

	r := gin.New()
	r.GET("/ws", h.RequireAuth(), NewChatHandler(nil, manager, sessions).ConnectWebSocket)
	server := httptest.NewServer(r)
	defer server.Close()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?room=1001"

	token, err := tokens.Issue(7)
	if err != nil {
		t.Fatal(err)
	}
	dialer := websocket.Dialer{Subprotocols: []string{wsBearerProtocol, token}}
	conn, resp, err := dialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("subprotocol handshake failed: %v", err)
	}
	defer conn.Close()
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != wsBearerProtocol {
		t.Fatalf("handshake echoed %q, want %q", got, wsBearerProtocol)
	}
	if got := conn.Subprotocol(); got != wsBearerProtocol {
		t.Fatalf("negotiated subprotocol %q, want %q", got, wsBearerProtocol)
	}
	select {
	case client := <-manager.Register:
		if client.UserID != 7 || client.Username != "alice" {
			t.Fatalf("identity = %d/%s, want 7/alice", client.UserID, client.Username)
		}
	case <-time.After(time.Second):
		t.Fatal("client registered via subprotocol was not accepted")
	}

	// 子协议里的 token 同样要验签，无效值必须在升级前被拒。
	bad := websocket.Dialer{Subprotocols: []string{wsBearerProtocol, "not-a-token"}}
	if conn, _, err := bad.Dial(wsURL, nil); err == nil {
		conn.Close()
		t.Fatal("invalid subprotocol token accepted")
	}
}

// TestSkipUserLookup 验证压测开关：关闭查询后不再碰用户表，
// 签名有效且未被撤销的 token 即使对应用户不存在也放行；未开启时仍然拒绝。
//
// 参数：t：Go 测试框架提供的测试上下文。
// 返回：无返回值；通过 t 报告测试结果，用户存储刻意留空。
func TestSkipUserLookup(t *testing.T) {
	gin.SetMode(gin.TestMode)
	logger.InitLogger("dev")

	tokens, _ := auth.NewTokens(strings.Repeat("s", 32))
	redisServer := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{
		Addr: redisServer.Addr(), MaxRetries: -1, ContextTimeoutEnabled: true,
	})
	defer redisClient.Close()

	// 存储里没有任何用户：FindByID 一律返回 gorm.ErrRecordNotFound
	h := NewAuthHandler(service.NewAuthService(&memoryUsers{}), tokens, auth.NewRedisBlacklist(redisClient))
	r := gin.New()
	r.GET("/me", h.RequireAuth(), h.Me)

	token, err := tokens.Issue(7)
	if err != nil {
		t.Fatal(err)
	}
	call := func() int {
		req := httptest.NewRequest("GET", "/me", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		return w.Code
	}

	if got := call(); got != 401 {
		t.Fatalf("默认应查库并因用户不存在拒绝，得到 %d", got)
	}

	h.DisableUserLookup()
	if got := call(); got != 200 {
		t.Fatalf("关闭查询后应放行，得到 %d", got)
	}

	// 关掉的只是用户存在性校验：token 本身仍然要验签
	badReq := httptest.NewRequest("GET", "/me", nil)
	badReq.Header.Set("Authorization", "Bearer not-a-token")
	badW := httptest.NewRecorder()
	r.ServeHTTP(badW, badReq)
	if badW.Code != 401 {
		t.Fatalf("关闭查询不等于放行伪造 token，得到 %d", badW.Code)
	}
}
