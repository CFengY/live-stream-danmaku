package api

import (
	"errors"
	"net/http"
	"strings"

	"github.com/CFengY/livestream-danmaku/internal/auth"
	"github.com/CFengY/livestream-danmaku/internal/model"
	"github.com/CFengY/livestream-danmaku/internal/repo"
	"github.com/CFengY/livestream-danmaku/internal/service"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

const authenticatedUserKey = "authenticatedUser"
const authenticatedIdentityKey = "authenticatedIdentity"

// wsBearerProtocol 是浏览器 WebSocket 用来携带 JWT 的子协议名。
// 原生 WebSocket API 无法设置 Authorization 头，前端改用
// new WebSocket(url, [wsBearerProtocol, token]) 传递；服务端读取同名请求头，
// 并在握手响应里回显该协议名，否则浏览器会主动断开。
const wsBearerProtocol = "bearer"

type AuthHandler struct {
	service   *service.AuthService
	tokens    *auth.Tokens
	blacklist auth.Blacklist
	// skipUserLookup 为 true 时 RequireAuth 不再查库，直接用 token 里的
	// 用户 ID 构造用户对象。只用于压测，见 DisableUserLookup。
	skipUserLookup bool
}

// DisableUserLookup 关闭受保护接口的用户存在性查询，只用于压测。
//
// 参数：接收者 h：认证处理器。
// 返回：无。
//
// 每个 WebSocket 握手原本都会查一次用户表；几千条并发连接会把 MySQL 打满，
// 查询超时导致握手失败、连接建立不起来。关掉之后只剩「验签 + 查黑名单」，
// 两者都不碰数据库。
//
// 代价是放弃「用户已被删除」这层校验：只要 token 签名有效且未被撤销就放行。
// 构造出的用户对象只有 ID，用户名为空。必须在开始对外服务之前调用。
func (h *AuthHandler) DisableUserLookup() { h.skipUserLookup = true }

// NewAuthHandler 创建注册、登录及请求鉴权的 HTTP 处理器。
//
// 参数：s：提供注册、密码校验和用户查询的认证服务；tokens：JWT 签发与校验组件；blacklist：共享的 token 撤销存储。
// 返回：*AuthHandler：组装好业务服务和 JWT 组件的处理器。
func NewAuthHandler(s *service.AuthService, tokens *auth.Tokens, blacklist auth.Blacklist) *AuthHandler {
	return &AuthHandler{service: s, tokens: tokens, blacklist: blacklist}
}

type credentials struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// readCredentials 从 JSON 请求体读取用户名和密码，并将请求体读取上限设为 4096 字节。
//
// 参数：c：当前 Gin 请求上下文，包含请求体和响应写入器。
// 返回：credentials：解析得到的凭据；bool：解析成功为 true，失败为 false，并写入 HTTP 400 响应；false 时调用方应停止处理。
func readCredentials(c *gin.Context) (credentials, bool) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
	var input credentials
	if err := c.ShouldBindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid credentials JSON"})
		return input, false
	}
	return input, true
}

// Register 处理用户注册请求，调用业务服务并将结果转换成 HTTP 响应。
//
// 参数：接收者 h：认证 HTTP 处理器；c：当前请求上下文，JSON 请求体包含 username 和 password。
// 返回：无 Go 返回值；通过 c 输出 JSON：成功为 201，参数错误为 400，用户名重复为 409，内部错误为 500。
func (h *AuthHandler) Register(c *gin.Context) {
	input, ok := readCredentials(c)
	if !ok {
		return
	}
	user, err := h.service.Register(c.Request.Context(), input.Username, input.Password)
	switch {
	case errors.Is(err, service.ErrInvalidInput):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	case errors.Is(err, repo.ErrUsernameTaken):
		c.JSON(http.StatusConflict, gin.H{"error": "username already exists"})
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": "registration failed"})
	default:
		c.JSON(http.StatusCreated, gin.H{"user": user})
	}
}

// Login 处理登录请求，密码验证成功后签发 JWT，并禁止缓存登录响应。
//
// 参数：接收者 h：认证 HTTP 处理器；c：当前请求上下文，JSON 请求体包含 username 和 password。
// 返回：无 Go 返回值；成功输出 HTTP 200，包含 access_token、token_type、expires_in 和 user；请求格式错误为 400，凭据错误为 401，内部错误为 500。
func (h *AuthHandler) Login(c *gin.Context) {
	input, ok := readCredentials(c)
	if !ok {
		return
	}
	user, err := h.service.Login(c.Request.Context(), input.Username, input.Password)
	if errors.Is(err, service.ErrInvalidCredentials) {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid username or password"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "login failed"})
		return
	}
	token, err := h.tokens.Issue(user.ID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "login failed"})
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, gin.H{"access_token": token, "token_type": "Bearer",
		"expires_in": int(auth.TokenTTL.Seconds()), "user": user})
}

// RequireAuth 构造鉴权中间件，校验 Bearer Token、Redis 撤销状态及用户是否仍存在。
//
// 参数：接收者 h：认证 HTTP 处理器；无普通参数。
// 返回：gin.HandlerFunc：接收 Gin 上下文的中间件；成功时将用户存入上下文并继续执行，认证失败输出 401，黑名单查询失败输出 503，用户查询异常输出 500，并终止处理链。
func (h *AuthHandler) RequireAuth() gin.HandlerFunc {
	// 匿名鉴权中间件：参数 c 为当前请求上下文；无返回值，通过响应或 c.Next 控制流程。
	return func(c *gin.Context) {
		identity, ok := h.verifyRequestToken(c)
		if !ok {
			return
		}
		revoked, err := h.blacklist.Contains(c.Request.Context(), identity.JTI)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "authentication temporarily unavailable"})
			return
		}
		if revoked {
			unauthorized(c)
			return
		}
		var user *model.User
		if h.skipUserLookup {
			// 压测模式：不查库，直接用 token 里的用户 ID。
			user = &model.User{ID: identity.UserID}
		} else {
			user, err = h.service.FindUser(c.Request.Context(), identity.UserID)
			if errors.Is(err, gorm.ErrRecordNotFound) {
				unauthorized(c)
				return
			}
			if err != nil {
				c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "authentication unavailable"})
				return
			}
		}
		c.Set(authenticatedUserKey, user)
		c.Set(authenticatedIdentityKey, identity)
		c.Next()
	}
}

// unauthorized 统一返回未授权响应并终止 Gin 请求处理链。
//
// 参数：c：需要拒绝的请求上下文。
// 返回：无 Go 返回值；写入 WWW-Authenticate: Bearer 响应头及 HTTP 401 JSON。
func unauthorized(c *gin.Context) {
	c.Header("WWW-Authenticate", "Bearer")
	c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid or missing access token"})
}

// currentUser 从 Gin 上下文中提取鉴权中间件保存的用户对象。
//
// 参数：c：当前请求上下文。
// 返回：*model.User：上下文中的用户；bool：对象存在、类型正确且非 nil 时为 true，否则为 false。
func currentUser(c *gin.Context) (*model.User, bool) {
	value, exists := c.Get(authenticatedUserKey)
	user, ok := value.(*model.User)
	return user, exists && ok && user != nil
}

// Me 返回当前认证用户的信息，并禁止缓存响应。
//
// 参数：接收者 h：认证 HTTP 处理器；c：经鉴权中间件处理的请求上下文。
// 返回：无 Go 返回值；成功输出 HTTP 200 和 user JSON（不包含密码哈希），缺少认证用户时输出 401。
func (h *AuthHandler) Me(c *gin.Context) {
	user, ok := currentUser(c)
	if !ok {
		unauthorized(c)
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, gin.H{"user": user})
}

// bearerToken 从请求中提取 JWT，支持两种携带方式。
//
// 首选 Authorization: Bearer <token>；浏览器原生 WebSocket API 无法设置请求头，
// 因此额外接受 Sec-WebSocket-Protocol: bearer, <token>，由前端
// new WebSocket(url, ["bearer", token]) 产生。JWT 的字符集是合法的子协议名，
// 不会触发浏览器的协议名校验。
//
// 参数：c：当前请求上下文。
// 返回：string：提取到的 JWT；两种方式都没有时返回空字符串。
func bearerToken(c *gin.Context) string {
	if parts := strings.Fields(c.GetHeader("Authorization")); len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
		return parts[1]
	}
	// 该头的值是逗号分隔的协议名列表，跳过协议名本身，其余即为 token。
	for _, part := range strings.Split(c.GetHeader("Sec-WebSocket-Protocol"), ",") {
		value := strings.TrimSpace(part)
		if value == "" || strings.EqualFold(value, wsBearerProtocol) {
			continue
		}
		return value
	}
	return ""
}

// verifyRequestToken 读取并验证请求中的 JWT，不查询用户或黑名单，供鉴权和幂等注销复用。
//
// 参数：接收者 h：认证处理器；c：包含 Authorization 或 Sec-WebSocket-Protocol 的 Gin 上下文。
// 返回：*auth.Identity：验签后的用户和 token 信息；bool：成功为 true，失败为 false 并输出 HTTP 401。
func (h *AuthHandler) verifyRequestToken(c *gin.Context) (*auth.Identity, bool) {
	raw := bearerToken(c)
	if raw == "" {
		unauthorized(c)
		return nil, false
	}
	identity, err := h.tokens.Verify(raw)
	if err != nil {
		unauthorized(c)
		return nil, false
	}
	return identity, true
}

// Logout 撤销当前 token，重复注销同一张尚未过期的有效 token 仍返回成功。
//
// 参数：接收者 h：认证处理器；c：携带 Bearer Token 的请求上下文，无需请求体。
// 返回：无 Go 返回值；写入黑名单成功返回 204，无效或过期 token 返回 401，Redis 写入失败返回 503。
func (h *AuthHandler) Logout(c *gin.Context) {
	// 不经过 RequireAuth，否则已进入黑名单的 token 无法进行幂等重试。
	identity, ok := h.verifyRequestToken(c)
	if !ok {
		return
	}
	if err := h.blacklist.Revoke(c.Request.Context(), identity.JTI, identity.ExpiresAt); err != nil {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "logout temporarily unavailable"})
		return
	}
	c.Header("Cache-Control", "no-store")
	c.Status(http.StatusNoContent)
}
