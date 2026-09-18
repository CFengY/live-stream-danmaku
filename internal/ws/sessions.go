package ws

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/charlesAcmen/livestream-danmaku/internal/auth"
	"github.com/redis/go-redis/v9"
)

// Sessions 独立管理 token 与连接的关联，关闭连接不受 Manager 广播队列阻塞影响。
type Sessions struct {
	redis     *redis.Client
	blacklist auth.Blacklist
	mu        sync.Mutex
	clients   map[string]map[*Client]struct{}
	expires   map[string]time.Time
	closed    bool
	started   bool
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// NewSessions 创建实例内的认证连接注册表。
// 参数：rdb 为共享 Redis 客户端，blacklist 为持久化 token 撤销存储。
// 返回：*Sessions；使用前须调用 Start 并在退出时调用 Close。
func NewSessions(rdb *redis.Client, blacklist auth.Blacklist) *Sessions {
	return &Sessions{redis: rdb, blacklist: blacklist, clients: make(map[string]map[*Client]struct{}), expires: make(map[string]time.Time)}
}

// Start 确认 Redis 撤销订阅建立后，启动通知处理和定期补查。
// 参数：接收者 s 是连接注册表，ctx 控制订阅生命周期。
// 返回：error；重复启动、注册表已关闭或 Redis 订阅失败时返回错误。
func (s *Sessions) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.started {
		return errors.New("sessions already started or closed")
	}
	ctx, cancel := context.WithCancel(ctx)
	sub := s.redis.Subscribe(ctx, auth.RevocationChannel)
	readyCtx, readyCancel := context.WithTimeout(ctx, 2*time.Second)
	_, err := sub.Receive(readyCtx)
	readyCancel()
	if err != nil {
		cancel()
		sub.Close()
		return err
	}
	s.cancel = cancel
	s.started = true
	s.wg.Add(1)
	go s.run(ctx, sub)
	return nil
}

// run 处理跨实例注销通知，每 3 秒补查黑名单以恢复订阅断线期间遗漏的通知。
// 参数：接收者 s 是注册表，ctx 控制退出，sub 是已建立的 Redis 订阅。
// 返回：无；退出时释放订阅，并关闭所有仍关联的连接。
func (s *Sessions) run(ctx context.Context, sub *redis.PubSub) {
	defer s.wg.Done()
	defer sub.Close()
	defer s.closeAll()
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	ch := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			s.disconnect(msg.Payload)
		case <-ticker.C:
			s.reconcile(ctx)
		}
	}
}

// Track 登记连接后再次查黑名单，确保并发注销不会漏掉尚在握手中的连接。
// 参数：接收者 s 是注册表，ctx 是请求上下文，identity 是已验签身份，client 是已升级的 WebSocket 客户端。
// 返回：error；未启动、token 过期/撤销或 Redis 故障时关闭连接并返回错误，成功为 nil。
func (s *Sessions) Track(ctx context.Context, identity *auth.Identity, client *Client) error {
	s.mu.Lock()
	if s.closed || !s.started || identity == nil || identity.JTI == "" || !identity.ExpiresAt.After(time.Now()) {
		s.mu.Unlock()
		client.Close()
		return errors.New("session unavailable or token expired")
	}
	if s.clients[identity.JTI] == nil {
		s.clients[identity.JTI] = make(map[*Client]struct{})
	}
	s.clients[identity.JTI][client] = struct{}{}
	s.expires[identity.JTI] = identity.ExpiresAt
	s.mu.Unlock()
	revoked, err := s.blacklist.Contains(ctx, identity.JTI)
	if err != nil || revoked {
		s.Untrack(identity.JTI, client)
		client.Close()
		return errors.New("token revoked or revocation check unavailable")
	}
	return nil
}

// Untrack 移除结束的连接及无连接的 token 索引。
// 参数：接收者 s 是注册表，jti 是 token 编号，client 是已结束的连接。
// 返回：无；可以对已移除的连接重复调用。
func (s *Sessions) Untrack(jti string, client *Client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.clients[jti], client)
	if len(s.clients[jti]) == 0 {
		delete(s.clients, jti)
		delete(s.expires, jti)
	}
}

// disconnect 关闭同一 token 在本实例上的所有连接，不影响其他登录。
// 参数：接收者 s 是注册表，jti 是从 Redis 通知或补查得到的 token 编号。
// 返回：无；先移出索引，再在锁外关闭连接。
func (s *Sessions) disconnect(jti string) {
	s.mu.Lock()
	clients := s.clients[jti]
	delete(s.clients, jti)
	delete(s.expires, jti)
	s.mu.Unlock()
	for client := range clients {
		client.Close()
	}
}

// reconcile 补查活跃 token，弥补 Pub/Sub 不持久化带来的通知丢失，并关闭到期连接。
// 参数：接收者 s 是注册表，ctx 是订阅生命周期上下文。
// 返回：无；Redis 查询失败时关闭该次快照中剩余连接，避免无法确认撤销状态时继续放行。
func (s *Sessions) reconcile(ctx context.Context) {
	s.mu.Lock()
	expires := make(map[string]time.Time, len(s.expires))
	for jti, expiry := range s.expires {
		expires[jti] = expiry
	}
	s.mu.Unlock()
	unavailable := false
	for jti, expiry := range expires {
		if unavailable || !expiry.After(time.Now()) {
			s.disconnect(jti)
			continue
		}
		revoked, err := s.blacklist.Contains(ctx, jti)
		if err != nil {
			unavailable = true
		}
		if revoked || err != nil {
			s.disconnect(jti)
		}
	}
}

// closeAll 禁止新连接登记，并关闭剩余连接。
// 参数：接收者 s 是连接注册表，无普通参数。
// 返回：无；可重复调用。
func (s *Sessions) closeAll() {
	s.mu.Lock()
	s.closed = true
	groups := s.clients
	s.clients = make(map[string]map[*Client]struct{})
	s.expires = make(map[string]time.Time)
	s.mu.Unlock()
	for _, clients := range groups {
		for client := range clients {
			client.Close()
		}
	}
}

// Close 取消订阅、关闭连接并等待后台任务退出。
// 参数：接收者 s 是注册表，无普通参数。
// 返回：无；可重复调用。
func (s *Sessions) Close() {
	s.mu.Lock()
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
	s.mu.Unlock()
	s.closeAll()
	s.wg.Wait()
}
