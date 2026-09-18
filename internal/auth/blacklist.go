package auth

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const blacklistPrefix = "auth:jwt:blacklist:"
const RevocationChannel = "auth:jwt:revoked"

const blacklistTimeout = 2 * time.Second

// Blacklist 提供 JWT 单个登录凭据的撤销存储，不保存完整 token。
type Blacklist interface {
	// Contains 查询撤销状态；ctx 是请求上下文，jti 是已验签 token 的唯一编号。
	// 返回 bool 表示是否已撤销，error 表示查询失败，失败时调用方必须拒绝请求。
	Contains(ctx context.Context, jti string) (bool, error)
	// Revoke 撤销凭据；ctx 是请求上下文，jti 是唯一编号，expiresAt 是 JWT 的过期时间。
	// 返回 error：成功为 nil，写入失败时不得向客户端报告注销成功。
	Revoke(ctx context.Context, jti string, expiresAt time.Time) error
}

type RedisBlacklist struct{ client *redis.Client }

// NewRedisBlacklist 创建基于 Redis 的黑名单，复用调用方提供的连接池。
//
// 参数：client：已配置地址和超时的 Redis 客户端，生命周期由调用方管理。
// 返回：*RedisBlacklist：供鉴权与注销流程使用的黑名单对象。
func NewRedisBlacklist(client *redis.Client) *RedisBlacklist {
	return &RedisBlacklist{client: client}
}

// Contains 查询指定 JWT 是否已被撤销，并为操作设置最长 2 秒的上下文。
//
// 参数：接收者 b：Redis 黑名单；ctx：请求上下文；jti：已通过验签的 token 唯一编号。
// 返回：bool：键存在时为 true；error：编号为空或 Redis 查询失败时返回错误。
func (b *RedisBlacklist) Contains(ctx context.Context, jti string) (bool, error) {
	if strings.TrimSpace(jti) == "" {
		return false, errors.New("missing token ID")
	}
	ctx, cancel := context.WithTimeout(ctx, blacklistTimeout)
	defer cancel()
	count, err := b.client.Exists(ctx, blacklistPrefix+jti).Result()
	return count > 0, err
}

// Revoke 原子写入撤销标记并广播 jti，通知所有服务实例关闭对应连接。
//
// 参数：接收者 b：Redis 黑名单；ctx：请求上下文；jti：已验签 token 的唯一编号；expiresAt：该 token 的过期时间。
// 返回：error：写入成功或 token 已到期为 nil；编号为空或 Redis 写入失败返回错误。
func (b *RedisBlacklist) Revoke(ctx context.Context, jti string, expiresAt time.Time) error {
	if strings.TrimSpace(jti) == "" {
		return errors.New("missing token ID")
	}
	if !expiresAt.After(time.Now()) {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, blacklistTimeout)
	defer cancel()
	// Lua 保证标记与通知在同一次 Redis 执行中完成；重试不会延长 JWT 的有效期。
	return b.client.Eval(ctx, `
redis.call('SET', KEYS[1], '1', 'EXAT', ARGV[1])
redis.call('PUBLISH', ARGV[2], ARGV[3])
return 1`, []string{blacklistPrefix + jti}, expiresAt.Unix(), RevocationChannel, jti).Err()
}
