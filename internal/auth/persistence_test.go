package auth

import (
	"context"
	"net"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// startPersistentRedis 启动隔离的真实 Redis，使用与 Compose 相同的 AOF 策略。
// 参数：t 是测试上下文，binary 是 redis-server 路径，dir 是数据目录，port 是临时监听端口。
// 返回：*exec.Cmd 为子进程，*redis.Client 为测试连接；启动失败终止测试，退出时自动清理。
func startPersistentRedis(t *testing.T, binary, dir, port string) (*exec.Cmd, *redis.Client) {
	t.Helper()
	cmd := exec.Command(binary, "--bind", "127.0.0.1", "--port", port, "--dir", dir, "--appendonly", "yes", "--appendfsync", "always", "--maxmemory-policy", "noeviction", "--save", "", "--logfile", filepath.Join(dir, "redis.log"))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{Addr: net.JoinHostPort("127.0.0.1", port), MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	// 匿名清理函数释放客户端和本测试创建的进程；无参数或返回值。
	t.Cleanup(func() { client.Close(); cmd.Process.Kill(); cmd.Wait() })
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if client.Ping(context.Background()).Err() == nil {
			return cmd, client
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("isolated Redis failed to start")
	return nil, nil
}

// TestBlacklistSurvivesRedisCrash 验证黑名单在 Redis 非正常退出后通过 AOF 恢复，且仍保留到期时间。
// 参数：t 是测试上下文；环境需安装 redis-server，否则明确跳过该集成测试。
// 返回：无；仅使用临时目录与本地临时端口，不影响现有 Redis。
func TestBlacklistSurvivesRedisCrash(t *testing.T) {
	binary, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server is required for the AOF recovery integration test")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	listener.Close()
	dir := t.TempDir()
	cmd, client := startPersistentRedis(t, binary, dir, port)
	ctx := context.Background()
	expiry := time.Now().Add(time.Hour).Truncate(time.Second)
	if err := NewRedisBlacklist(client).Revoke(ctx, "durable-login", expiry); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	cmd.Wait()
	client.Close()
	_, restarted := startPersistentRedis(t, binary, dir, port)
	if revoked, err := NewRedisBlacklist(restarted).Contains(ctx, "durable-login"); err != nil || !revoked {
		t.Fatalf("revocation lost after crash: %v %v", revoked, err)
	}
	ttl, err := restarted.TTL(ctx, blacklistPrefix+"durable-login").Result()
	if err != nil || ttl <= 0 || ttl > time.Hour {
		t.Fatalf("expiry lost after restart: %s %v", ttl, err)
	}
}
