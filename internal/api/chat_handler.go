// DDD,domain drived design,领域驱动设计
// Controller/Handler
package api

import (
	"github.com/CFengY/livestream-danmaku/internal/auth"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/CFengY/livestream-danmaku/internal/logger"
	"github.com/CFengY/livestream-danmaku/internal/service"
	"github.com/CFengY/livestream-danmaku/internal/ws"
	"go.uber.org/zap"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// upgrader 使用默认的同源校验，只允许同源浏览器连接。
//
// Subprotocols 必须登记 wsBearerProtocol：浏览器用子协议携带 JWT 时会要求服务端
// 在握手响应里回显其中一项，否则会主动断开连接。
var upgrader = websocket.Upgrader{Subprotocols: []string{wsBearerProtocol}}

type ChatHandler struct {
	service  *service.ChatService
	manager  *ws.Manager
	sessions *ws.Sessions
}

// NewChatHandler 创建弹幕 HTTP 和 WebSocket 处理器。
//
// 参数：s：弹幕业务服务；m：管理房间、客户端及广播的 WebSocket Manager；sessions：按 JWT 管理连接撤销的注册表。
// 返回：*ChatHandler：持有业务服务和连接管理器的处理器。
func NewChatHandler(s *service.ChatService, m *ws.Manager, sessions *ws.Sessions) *ChatHandler {
	return &ChatHandler{
		service:  s,
		manager:  m,
		sessions: sessions,
	}
}

// ConnectWebSocket 校验认证用户及房间参数，将 HTTP 升级为 WebSocket，并注册连接和启动消息收发。
//
// 参数：接收者 h：弹幕处理器；c：包含认证用户及 room 查询参数的 Gin 请求上下文；用户身份不从 uid/name 参数获取。
// 返回：无 Go 返回值；未认证返回 401，房间参数错误返回 400；升级成功后持续读取消息直到连接结束，升级失败记录日志。
func (h *ChatHandler) ConnectWebSocket(c *gin.Context) {
	user, ok := currentUser(c)
	if !ok {
		unauthorized(c)
		return
	}
	identityValue, _ := c.Get(authenticatedIdentityKey)
	identity, ok := identityValue.(*auth.Identity)
	if !ok || identity == nil {
		unauthorized(c)
		return
	}
	room := strings.TrimSpace(c.Query("room"))
	if room == "" || utf8.RuneCountInString(room) > 50 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "room must contain 1-50 characters"})
		return
	}

	// 4. Upgrade Protocol
	// upgrade HTTP connection to WebSocket connection
	// HTTP:short connection per request&response
	// WebSocket:long connection, keep-alive
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		logger.Log.Error("[API] Upgrade failed", zap.Error(err))
		return
	}

	// 5. Create Client
	client := h.manager.NewClient(user.ID, user.Username, room, conn)

	// 先登记再复查黑名单，封堵“鉴权通过后、握手注册前恰好注销”的竞态。
	if err := h.sessions.Track(c.Request.Context(), identity, client); err != nil {
		client.Close()
		return
	}
	defer h.sessions.Untrack(identity.JTI, client)

	// 6. Register to Manager
	h.manager.Register <- client

	// 7. Start Pumps
	go client.WritePump()
	//dependency injection:
	//inject manager to client rather than storing manager pointer in client struct
	client.ReadPump(h.manager)
}

// HandlePlaybackRequest handles GET /api/v1/playback
// Example: GET /api/v1/playback?room=1001&time=2026-01-14T17:40:31Z
// func (h *ChatHandler) HandlePlaybackRequest(c *gin.Context) {
// 	roomID := c.Query("room")
// 	if roomID == "" {
// 		c.JSON(http.StatusBadRequest, gin.H{"error": "room_id is required"})
// 		return
// 	}

// 	// 2. Parse Time
// 	// Front-end should send time in standard format (e.g., RFC3339)
// 	timeStr := c.Query("time")
// 	var cTime time.Time
// 	var err error

// 	if timeStr != "" {
// 		// RFC3339 is like "2006-01-02T15:04:05Z07:00"
// 		// This is the standard format for JSON APIs.
// 		cTime, err = time.Parse(time.RFC3339, timeStr)
// 		if err != nil {
// 			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid time format, use RFC3339"})
// 			return
// 		}
// 	} else {
// 		// If no time provided, maybe start from the beginning?
// 		// Or handle as error? Let's assume start from zero (beginning of recording).
// 		cTime = time.Time{}
// 	}

// 	// 3. Call Service
// 	msgs, err := h.service.GetPlaybackDanmaku(roomID, cTime)
// 	if err != nil {
// 		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to fetch messages"})
// 		return
// 	}

// 	// 4. Return JSON
// 	c.JSON(http.StatusOK, gin.H{
// 		"data":  msgs,
// 		"count": len(msgs),
// 	})
// }
