# 🎬 Live-Stream-Danmaku — 高性能直播弹幕后端系统

> Bilibili / YouTube 级直播弹幕系统，Go 语言从零搭建，单机支撑 **6万+ 长连接**、**150万 QPS 下行广播**。

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.25-00ADD8?style=flat&logo=go" alt="Go">
  <img src="https://img.shields.io/badge/Redis-Pub%2FSub-DC382D?style=flat&logo=redis&logoColor=white" alt="Redis">
  <img src="https://img.shields.io/badge/Kafka-Async%20Producer-231F20?style=flat&logo=apachekafka&logoColor=white" alt="Kafka">
  <img src="https://img.shields.io/badge/MySQL-8.0-4479A1?style=flat&logo=mysql&logoColor=white" alt="MySQL">
</p>

---

## ❓ 项目背景

直播弹幕系统看似简单，实则暗藏多个技术难点：

1. **高并发连接** — 几十万人同时在线，服务器如何抗住？
2. **广播风暴** — 1 条弹幕如何实时发给同一直播间的几万用户？
3. **削峰填谷** — 瞬时百万条弹幕，MySQL 怎么撑住不崩？
4. **数据一致性** — 分布式环境下，在线人数、点赞数如何实时且准确？

本项目是对上述问题的完整工程实践。

---

## 📊 性能数据

在本地 WSL2 环境（模拟单机物理机）下测得：

| 指标 | 数据 |
|------|------|
| ⚡ 连接能力 | 稳定支撑 **6万+** 静态长连接（受限于本地端口/内存） |
| 🚀 吞吐极限 | 峰值下行广播达 **150万 QPS** |
| ⬆️ 上行处理 | 单机稳定处理 **2.5万 QPS** 上行请求（写入 Redis + Kafka） |
| 🛡️ 交付保障 | 极限负载下，周期丢包率 **< 1%**，系统稳定无 Error |
| 💾 落盘效率 | Kafka 消费者批量写入，**500万条积压弹幕 2 分钟内全部落盘**，平均 40k QPS |

另外实现了直播房间在线人数 + 点赞数定时广播。

---

## 🏗️ 系统架构

```
┌─────────────┐     WebSocket      ┌──────────────────────────────────────────┐
│   Client     │ ◄──────────────► │         Go Server (Gin + Gorilla WS)      │
│  (浏览器/APP) │                   │                                          │
└─────────────┘                   │  ┌─────────┐  ┌──────────┐  ┌─────────┐ │
                                  │  │ Handler  │─►│ Service  │─►│  Repo   │ │
                                  │  └────┬────┘  └──────────┘  └────┬────┘ │
                                  │       │                          │       │
                                  │       ▼                          ▼       │
                                  │  ┌─────────────────────────────────┐    │
                                  │  │        WebSocket Manager         │    │
                                  │  │  ┌───────────────────────────┐  │    │
                                  │  │  │  Register / Unregister    │  │    │
                                  │  │  │  Broadcast Channel        │  │    │
                                  │  │  │  Rooms Map (RoomID→Clients)│ │    │
                                  │  │  │  100 Broadcast Workers    │  │    │
                                  │  │  │  sync.Pool (GC 优化)      │  │    │
                                  │  │  └───────────────────────────┘  │    │
                                  │  └──────────┬──────────┬────────────┘    │
                                  └─────────────┼──────────┼─────────────────┘
                                                │          │
                              ┌─────────────────▼──┐  ┌────▼──────────────┐
                              │   Redis (Pub/Sub)   │  │  Kafka (Async)    │
                              │   ┌──────────────┐  │  │  ┌─────────────┐ │
                              │   │ room:{id}:   │  │  │  │ danmaku_    │ │
                              │   │   pubsub     │  │  │  │ save_topic  │ │
                              │   ├──────────────┤  │  │  └──────┬──────┘ │
                              │   │ room:{id}:   │  │  └─────────┼────────┘
                              │   │   likes      │  │            │
                              │   ├──────────────┤  │   ┌────────▼────────┐
                              │   │ room:{id}:   │  │   │ Kafka Consumer  │
                              │   │   online:{s} │  │   │ Group (Batch)   │
                              │   └──────────────┘  │   └────────┬────────┘
                              └────────────────────┘            │
                                                          ┌─────▼─────┐
                                                          │  MySQL 8.0 │
                                                          │  (GORM)    │
                                                          └───────────┘
```

---

## 💡 技术选型与设计

### 1. 🚀 Server 层

- **Go + Gin + Gorilla WebSocket**：协程处理长 WebSocket 连接，内存占用极低，天然适合直播间用户连接
- **分层架构**：Controller → Service → Repo，依赖注入，职责清晰
- **策略模式**：`Dispatcher` + `ActionRegistry` 路由不同消息类型（弹幕 / 点赞 / 统计）

### 2. 📡 分布式消息 — Redis

- **Redis Pub/Sub**：实现多台服务器之间的弹幕实时广播，秒级送达
- **按直播间房号区分频道**：`room:{roomID}:pubsub`，天然隔离
- **Redis 原子计数**：`INCRBY` 处理点赞的超高频读写
- **心跳式在线人数**：每 3 秒各 Server 上报本机在线数（带 TTL），聚合计算全局在线人数，Server 宕机自动过期

### 3. 📈 削峰填谷 — Kafka

- **Async Producer**：作为海量弹幕的缓冲池，异步写入，不阻塞广播链路
- **Snappy 压缩 + 批量 Flush**：减少网络请求次数，提升吞吐
- **Consumer Group + 批量落盘**：`dbWorker` 协程从 Channel 消费，攒够 batchSize 或超时后批量 `INSERT`，500万积压弹幕 2 分钟落盘

### 4. 🛡️ 广播优化

- **Sharding Workers**：100 个 `broadcastWorker` 协程并行消费 Job Channel，避免单点瓶颈
- **sync.Pool 复用 Client 切片**：减少 GC 压力，避免频繁 `make([]*Client)`
- **非阻塞 safeSend**：Client `Send` Channel 缓冲 4096，满时跳过而非阻塞 Worker
- **读写锁分离**：`RLock` 广播遍历 + `Lock` 注册/注销，广播不阻塞连接管理

### 5. ⚙️ 配置管理

- **Viper + 三层叠加**：默认层 / 本地覆盖层 / 环境变量，只有 `internal/config` 引用 Viper，将来换实现只动一个包
- **依赖注入取代自建连接**：`NewManager` 不再自己 new Redis/Kafka 客户端，改为由 main 建好并注入，配置来源与连接生命周期都收在入口
- **启动即校验**：地址非空、枚举取值、以及 `online_ttl > 2×broadcast_interval` 这类跨字段约束都在启动时拦下，不合法直接拒绝启动
- **派生默认值**：`ws.online_ttl` 留 0 时按 `2×broadcast_interval + 1s` 派生，避免使用者只调大广播间隔就撞上隐含约束
- **密钥不落库**：`config.default.yaml` 只放 docker-compose 的本地默认值，`JWT_SECRET` 走环境变量

---

## 📁 项目结构

```
.
├── cmd/
│   ├── server/             # 弹幕 WebSocket 服务器入口
│   ├── consumer/           # Kafka 消费者落盘服务入口
│   ├── client/             # 交互式 CLI 客户端
│   └── benchmark/          # 压测工具（WebSocket + Kafka Producer）
│       └── kafka/          # Kafka 纯写入吞吐压测
├── internal/
│   ├── api/                # Handler 层 (Gin Controller + WebSocket Upgrade)
│   ├── service/            # Service 层 (业务逻辑)
│   ├── repo/               # Repo 层 (GORM 数据访问)
│   ├── model/              # 数据模型 (WsPacket / DanmakuMessage / StatsData / Like / User)
│   ├── ws/                 # WebSocket 核心 (Manager / Client / Dispatcher / Router / Sessions)
│   ├── auth/               # JWT 签发与校验、Redis 撤销黑名单
│   ├── consumer/           # Kafka 消费者 Handler (批量落盘 + 重试)
│   ├── config/             # 配置加载与校验 (Viper + YAML)
│   ├── infra/              # 基础设施 (Redis / Kafka / MySQL 初始化)
│   └── logger/             # Zap 日志 (dev 彩色 / prod JSON)
├── web/                    # 浏览器前端 (React + Vite)，见下文「前端」
│   └── src/
│       ├── api/            # 接口调用与 WebSocket 连接（含重连）
│       ├── components/     # 界面组件 (舞台 / 弹幕层 / OSD / 速率条 / 输入栏)
│       ├── hooks/          # 会话与房间连接的生命周期
│       ├── lib/            # 弹幕轨道分配、协议类型、遥测总线
│       └── styles/         # 设计令牌与样式
├── deploy/                 # 容器化相关
│   ├── entrypoint.sh       # 镜像入口，按第一个参数分发 server / consumer / client
│   └── config.docker.yaml  # Docker 覆盖层，地址指向 compose 服务名
├── Dockerfile              # 三个角色共用一个镜像，默认构建为 linux/amd64
├── config.default.yaml     # 默认配置层，随仓库提交
├── config.example.yaml     # 本地覆盖层模板
├── docker-compose.yaml     # 一键启动 Redis + MySQL + Zookeeper + Kafka + 应用
├── go.mod
├── go.sum
└── live-stream-danmaku.tar #镜像包（amd64架构）
```

---

## 🔌 WebSocket 协议

所有通信均使用 `WsPacket` 信封格式：

```json
{
  "type": 101,
  "room_id": "room_0",
  "data": { ... }
}
```

| type | 常量 | 方向 | data 内容 |
|------|------|------|-----------|
| 101 | `TypeDanmaku` | C→S / S→C | `{"room_id":"...", "user_id":123, "content":"hello", "send_time":"..."}` |
| 102 | `TypeStats` | S→C | `{"online":50000, "likes":12000}` |
| 103 | `ActionLike` | C→S | `{"count":1}` |

---

## 🚀 快速开始

### 前置依赖

- Go 1.25+
- Docker & Docker Compose

### 1. build镜像

```bash
# 打包镜像
docker build -t danmaku:local .

# 导出镜像（如果需要跨机部署）
docker save -o live-stream-danmaku.tar danmaku:local
```

### 1. 启动服务

```bash
# 设置至少 32 字节的随机密钥。重启及多个实例必须使用同一份密钥。
# 也可以写进 config.yaml 的 server.jwt_secret，但环境变量优先级更高。
export JWT_SECRET="$(openssl rand -hex 32)"

# 导入镜像包(如果需要跨机部署)
docker load -i live-stream-danmaku.tar

# 一键启动后端服务
docker-compose up -d
```

将启动 Redis MySQL、Zookeeper 、Kafka 、server应用（8080）。

### 2. 启动消费者

```bash
docker run --rm danmaku:local consumer
```

### 3. 注册账号(如果不需要压测，则跳转[前端登录](#️-前端))

```bash
curl -sS http://localhost:8080/api/v1/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"example-password-123"}'
```

用户名会转为小写，允许 3–50 位字母、数字和下划线；密码 8–72 字节。重名返回 409，
换个用户名即可。

### 4. 登录并保存 token

```bash
curl -sS http://localhost:8080/api/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"example-password-123"}'
```

响应形如：

```json
{"access_token":"eyJhbGciOi...","token_type":"Bearer","expires_in":7200,
 "user":{"id":1,"username":"alice"}}
```

把 `access_token` 存入环境变量，下一步的客户端与压测都读它：

```bash
export DANMAKU_TOKEN='粘贴上面的 access_token'
```

有效期是 `expires_in` 秒（2 小时），过期后重新登录即可。WebSocket 握手与受保护接口都要带它。

### 5. 连接客户端

```bash
# 交互式 CLI 客户端，自动读取上一步设置的 DANMAKU_TOKEN
go run ./cmd/client -room 1001

# 输入文字发送弹幕，输入 1 发送点赞
```

### 6. 压测

```bash
# WebSocket 压测（默认 30000 连接）；需设置 DANMAKU_TOKEN
# 默认连接 8081 / 8082，两实例需使用同一 JWT_SECRET、数据库和 Redis。
go run ./cmd/benchmark -c 60000 -r 1s

# Kafka 纯写入吞吐压测
go run ./cmd/benchmark/kafka
```

---

## 🖥️ 前端

`web/` 是一个 React + Vite 的单页应用，直接在浏览器里进房间、发弹幕、点赞。

```bash
cd web
npm install
npm run dev          # http://localhost:5173
```

### 界面

![alt text](image/登陆界面.png)

![alt text](image/直播界面1.png)

![alt text](image/直播界面2.png)

---

## 🧩 核心流程

### 弹幕发送流程

```
Client ──WS──► Handler ──► Router (TypeDanmaku)
                                │
                    ┌───────────┼───────────┐
                    ▼                       ▼
            Kafka Async Producer      Redis Pub/Sub
            (持久化缓冲)              (跨服务器广播)
                    │                       │
                    ▼                       ▼
            Kafka Cluster          其他 Server 的
                                       subscribeToRoom
                                           │
                                           ▼
                                  broadcastToLocalClients
                                           │
                                           ▼
                                  100 Workers ──► Client.Send
```

### 在线人数 / 点赞数广播流程

```
Manager (每3秒 Ticker)
    │
    ├─ 1. 本地点赞批量聚合 → Redis INCRBY
    ├─ 2. 上报本机在线数 (SETEX + TTL) → Redis Pipeline
    ├─ 3. 聚合全局在线数 (SMembers + MGet)
    ├─ 4. 获取全局点赞数 (GET)
    │
    ▼
broadcastToLocalClients (TypeStats)
    │
    ▼
所有本房间客户端收到 {"online": N, "likes": M}
```

---

## 📌 技术亮点

- **信封协议设计**：`WsPacket` + `json.RawMessage` 延迟解析，路由层无需反序列化内部数据
- **双缓冲落盘**：Consumer `dbWorker` 攒批写入，`buffer[:0]` 复用底层数组，零分配
- **优雅退出**：Client `sync.Once` + `done` Channel；Consumer `Cleanup` 关闭 `msgChan` + `wg.Wait` 确保数据刷完
- **Kafka 背压**：`msgChan` 满时阻塞 `ConsumeClaim`，自然限速
- **Server 心跳**：Redis Key 带 TTL，Server 宕机后自动清理，在线数自动修正

---

## 🛣️ 未来规划

- [x] 用户注册、登录、JWT 鉴权接入
- [x] 配置文件化（Viper / YAML）
- [x] 浏览器前端（React + Vite，子协议携带 JWT）
- [ ] Kubernetes 部署 + HPA 弹性伸缩
- [ ] 弹幕敏感词过滤
- [ ] WebSocket 压缩扩展 (permessage-deflate)
- [ ] gRPC 内部通信
- [ ] Prometheus + Grafana 监控
