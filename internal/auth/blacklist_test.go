package auth

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// TestRedisBlacklist 验证 Redis 撤销标记的隔离、原子到期、重复写入和错误传播。
//
// 参数：t：Go 测试上下文，用于启动隔离的 Redis 模拟服务和报告失败。
// 返回：无；通过断言报告测试结果，不连接开发环境 Redis。
func TestRedisBlacklist(t *testing.T) {
	server := miniredis.RunT(t)
	now := time.Now().Truncate(time.Second)
	server.SetTime(now)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1, ContextTimeoutEnabled: true})
	defer client.Close()
	blacklist := NewRedisBlacklist(client)
	ctx := context.Background()
	expiry := now.Add(time.Hour)
	if revoked, err := blacklist.Contains(ctx, "first"); err != nil || revoked {
		t.Fatalf("fresh token: %v %v", revoked, err)
	}
	if err := blacklist.Revoke(ctx, "first", expiry); err != nil {
		t.Fatal(err)
	}
	if revoked, err := blacklist.Contains(ctx, "first"); err != nil || !revoked {
		t.Fatalf("revoked token: %v %v", revoked, err)
	}
	if revoked, err := blacklist.Contains(ctx, "second"); err != nil || revoked {
		t.Fatal("other token revoked")
	}
	key := "auth:jwt:blacklist:first"
	if value, err := server.Get(key); err != nil || value != "1" {
		t.Fatalf("unexpected stored value: %q %v", value, err)
	}
	if ttl := server.TTL(key); ttl != time.Hour {
		t.Fatalf("initial TTL: %s", ttl)
	}
	// 同时推进模拟服务器的绝对时间与键的 TTL，避免测试依赖真实等待。
	server.FastForward(10 * time.Minute)
	server.SetTime(now.Add(10 * time.Minute))
	if err := blacklist.Revoke(ctx, "first", expiry); err != nil {
		t.Fatal(err)
	}
	if ttl := server.TTL(key); ttl != 50*time.Minute {
		t.Fatalf("repeat logout extended expiry: %s", ttl)
	}
	server.FastForward(50 * time.Minute)
	if revoked, err := blacklist.Contains(ctx, "first"); err != nil || revoked {
		t.Fatal("expired blacklist entry retained")
	}
	if err := blacklist.Revoke(ctx, "expired", now.Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if server.Exists("auth:jwt:blacklist:expired") {
		t.Fatal("stored already expired token")
	}
	if err := blacklist.Revoke(ctx, "", expiry); err == nil {
		t.Fatal("empty jti accepted")
	}
	if _, err := blacklist.Contains(ctx, " "); err == nil {
		t.Fatal("blank jti accepted")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := blacklist.Contains(cancelled, "first"); err == nil {
		t.Fatal("query ignored cancellation")
	}
	if err := blacklist.Revoke(cancelled, "first", expiry); err == nil {
		t.Fatal("write ignored cancellation")
	}
	server.SetError("ERR simulated Redis failure")
	if _, err := blacklist.Contains(ctx, "first"); err == nil {
		t.Fatal("query failure swallowed")
	}
	if err := blacklist.Revoke(ctx, "first", expiry); err == nil {
		t.Fatal("write failure swallowed")
	}
}
