package infra

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/CFengY/livestream-danmaku/internal/config"
	"github.com/CFengY/livestream-danmaku/internal/logger"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Redis Key Templates (Centralized management to avoid typos)
const (
	KeyRoomPubSub       = "room:%s:pubsub"    // Channel for Redis Pub/Sub
	KeyRoomLikes        = "room:%s:likes"     // Counter for likes
	KeyRoomOnline       = "room:%s:online:*"  // Counter for online users of a room
	KeyRoomServerOnline = "room:%s:online:%s" // Counter for online users of a server
	KeyServerOfRoom     = "room:%s:servers"   // server lists for a specific room
	RedisCancelTimeout  = 2 * time.Second
)

// InitRedisClient 创建共享 Redis 客户端，启用请求上下文超时。
//
// 参数：cfg：Redis 地址、凭据、逻辑库与连接池大小。
// 返回：*redis.Client：惰性连接的客户端，实际连接错误由后续命令返回。
func InitRedisClient(cfg config.RedisConfig) *redis.Client {
	// Initialize Redis client.
	// Lazy loading: only create Redis client when first time trying to contact
	rdb := redis.NewClient(&redis.Options{
		Addr:                  cfg.Addr,
		Password:              cfg.Password,
		DB:                    cfg.DB,
		PoolSize:              cfg.PoolSize, // 0 表示沿用 go-redis 默认值
		ContextTimeoutEnabled: true,         // 让黑名单等操作的上下文期限约束网络等待
	})
	return rdb
}

// RoomMessage 是一条待发布到房间频道的消息。
type RoomMessage struct {
	RoomID  string
	Payload []byte
}

// PublishBatch 用一次网络往返把多条消息发布到各自的房间频道。
//
// 逐条 Publish 时每条都要一次往返，而弹幕本身很小，往返开销远大于消息本身：
// 实测单条同步 Publish 在 Manager 的循环里要 13ms，而 Redis 自己只花 2.55µs。
// 用 pipeline 把一批命令合并成一次往返后，同样的延迟下吞吐提升到批大小的倍数。
//
// 参数：rdb：Redis 客户端；messages：待发布的消息，按顺序发布。
// 返回：error：执行失败时的错误；调用方负责记录，投递本身已尽力。
func PublishBatch(rdb *redis.Client, messages []RoomMessage) error {
	if len(messages) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), RedisCancelTimeout)
	defer cancel()

	pipe := rdb.Pipeline()
	for _, message := range messages {
		pipe.Publish(ctx, fmt.Sprintf(KeyRoomPubSub, message.RoomID), message.Payload)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// PublishToRoom sends a message to a specific room's Redis channel.
func PublishToRoom(rdb *redis.Client, roomID string, payload []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), RedisCancelTimeout)
	defer cancel()

	channel := fmt.Sprintf(KeyRoomPubSub, roomID)

	err := rdb.Publish(ctx, channel, payload).Err()
	if err != nil {
		logger.Log.Error("[REDIS INFRA] Publish failed",
			zap.String("room", roomID),
			zap.Error(err),
		)
	}
}

// IncrRoomLikes increments the like counter for a specific room.
func IncrRoomLikes(rdb *redis.Client, roomID string, count uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), RedisCancelTimeout)
	defer cancel()

	key := fmt.Sprintf(KeyRoomLikes, roomID)

	// Use IncrBy to support batch likes (CmdLike.Count)
	err := rdb.IncrBy(ctx, key, int64(count)).Err()
	if err != nil {
		logger.Log.Error("[REDIS INFRA] Increment likes failed",
			zap.String("room", roomID),
			zap.Error(err),
		)
	}
}

// UpdateOnlineCount modifies the online counter (delta can be 1 or -1).
// func UpdateOnlineCount(rdb *redis.Client, roomID string, delta int64) {
// 	ctx, cancel := context.WithTimeout(context.Background(), RedisCancelTimeout)
// 	defer cancel()

// 	key := fmt.Sprintf(KeyRoomOnline, roomID)

// 	var err error
// 	if delta > 0 {
// 		err = rdb.Incr(ctx, key).Err()
// 	} else {
// 		err = rdb.Decr(ctx, key).Err()
// 	}

//		if err != nil {
//			logger.Log.Error("[REDIS INFRA] Failed to update online count",
//				zap.String("room", roomID),
//				zap.Int64("delta", delta),
//				zap.Error(err),
//			)
//		}
//	}
//
// UpdateServerOnline sets the absolute count for a specific server instance with a short TTL.
// This acts as a heartbeat. If the server crashes, this key will expire automatically.
func UpdateServerOnline(rdb *redis.Client, roomID string, serverID string, count int, ttl time.Duration) {
	ctx := context.Background()
	countKey := fmt.Sprintf(KeyRoomServerOnline, roomID, serverID)
	registryKey := fmt.Sprintf(KeyServerOfRoom, roomID)

	// Use Pipeline to reduce network RTT
	pipe := rdb.Pipeline()
	// 1. Update the count with TTL
	pipe.Set(ctx, countKey, count, ttl)
	// 2. Add serverID to the registry set (no expiration for Set members)
	pipe.SAdd(ctx, registryKey, serverID)

	_, err := pipe.Exec(ctx) // 一次网络往返执行上述两个命令
	if err != nil {
		logger.Log.Error("[REDIS INFRA] Failed to report server stats", zap.Error(err))
	}

	// SETEX: Set value and Expiration together (Atomic)
	// We set TTL to 5 seconds. Since broadcastStats runs every 3 seconds,
	// this key will be kept alive as long as the server is running.
	// err := rdb.Set(context.Background(), key, count, 5*time.Second).Err()
	// if err != nil {
	// 	logger.Log.Error("[REDIS] Failed to update server online count",
	// 		zap.String("room", roomID),
	// 		zap.Error(err))
	// }
}

// GetTotalOnline aggregates online counts from all active servers for a room.
func GetTotalOnline(rdb *redis.Client, roomID string) uint64 {
	ctx, cancel := context.WithTimeout(context.Background(), RedisCancelTimeout)
	defer cancel()
	registryKey := fmt.Sprintf(KeyServerOfRoom, roomID)
	serverIDs, err := rdb.SMembers(ctx, registryKey).Result()
	if err != nil || len(serverIDs) == 0 {
		return 0
	}

	//Prepare keys for MGet
	keys := make([]string, len(serverIDs))
	for i, serverId := range serverIDs {
		keys[i] = fmt.Sprintf(KeyRoomServerOnline, roomID, serverId)
	}

	// Match pattern: room:1001:online:*
	// This finds keys from all servers currently reporting for this room.
	// pattern := fmt.Sprintf(KeyRoomOnline, roomID)

	// MGet counts
	values, err := rdb.MGet(ctx, keys...).Result()
	if err != nil {
		logger.Log.Error("[REDIS INFRA] Failed to scan online keys", zap.Error(err))
		return 0
	}

	// 1. Find all keys matching the pattern
	// In production with millions of keys, ensure your Redis structure prevents scanning too much.
	// Since we scan specific room prefix, it only returns keys equal to Server Count (e.g., 2-10), which is fast.
	// keys, err := rdb.Keys(ctx, pattern).Result()
	// if err != nil {
	// 	logger.Log.Error("[REDIS INFRA] Failed to scan online keys", zap.Error(err))
	// 	return 0
	// }

	// if len(keys) == 0 {
	// 	return 0
	// }

	// 2. Get values for all these keys
	// MGet is more efficient than looping Get
	// values, err := rdb.MGet(ctx, keys...).Result()
	// if err != nil {
	// 	logger.Log.Error("[REDIS] Failed to mget online values", zap.Error(err))
	// 	return 0
	// }

	// 3. Sum them up
	var total uint64 = 0
	for i, val := range values {
		if val == nil {
			// This server's key expired -> Server might have crashed
			// Clean up the registry set asynchronously
			go rdb.SRem(ctx, registryKey, serverIDs[i])
			continue
		}
		// Redis returns values as string (or int depending on adapter), usually string in Go-Redis
		if s, ok := val.(string); ok {
			if i, err := strconv.ParseUint(s, 10, 64); err == nil {
				total += i
			}
		}
	}

	return total
}

// GetRoomLikes gets the total likes.
func GetRoomLikes(rdb *redis.Client, roomID string) uint64 {
	ctx, cancel := context.WithTimeout(context.Background(), RedisCancelTimeout)
	defer cancel()
	key := fmt.Sprintf(KeyRoomLikes, roomID)

	val, err := rdb.Get(ctx, key).Result()
	if err != nil {
		if err == redis.Nil {
			return 0
		}
		logger.Log.Error("[REDIS INFRA] Get likes failed", zap.Error(err))
		return 0
	}

	count, _ := strconv.ParseUint(val, 10, 64)
	return count
}

// GetRoomStats fetches Online count and Likes count in one go.
// This is used by the periodic broadcastStats in Manager.
// func GetRoomStats(rdb *redis.Client, roomID string) (uint64, uint64) {
// 	ctx, cancel := context.WithTimeout(context.Background(), RedisCancelTimeout)
// 	defer cancel()
// 	onlineKey := fmt.Sprintf(KeyRoomOnline, roomID)
// 	likesKey := fmt.Sprintf(KeyRoomLikes, roomID)

// 	// Use Pipeline (Batch Request)
// 	// Instead of: Request -> Wait -> Response -> Request -> Wait -> Response
// 	// We do: Request + Request -> Wait -> Response + Response
// 	pipe := rdb.Pipeline()

// 	// Queue commands
// 	onlineCmd := pipe.Get(ctx, onlineKey)
// 	likesCmd := pipe.Get(ctx, likesKey)
// 	// 4. Execute Batch
// 	_, err := pipe.Exec(ctx)

// 	// Error Handling:
// 	// If redis returns redis.Nil (key not found), it means count is 0.
// 	// We only care about connection errors.
// 	if err != nil && err != redis.Nil {
// 		logger.Log.Warn("[REDIS INFRA] Failed to fetch stats pipeline",
// 			zap.String("room", roomID),
// 			zap.Error(err),
// 		)
// 		// Even if error occurs, we try to return 0s
// 	}

// 	// 5. Extract Values
// 	// .Uint64() automatically returns 0 if the key doesn't exist or error occurred.
// 	onlineVal, _ := onlineCmd.Uint64()
// 	likesVal, _ := likesCmd.Uint64()

// 	return onlineVal, likesVal
// }
