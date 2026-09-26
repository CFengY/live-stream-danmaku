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
│   ├── server/          # 弹幕 WebSocket 服务器入口
│   ├── consumer/        # Kafka 消费者落盘服务入口
│   ├── client/          # 交互式 CLI 客户端
│   └── benchmark/       # 压测工具（WebSocket + Kafka Producer）
│       └── kafka/       # Kafka 纯写入吞吐压测
├── internal/
│   ├── api/             # Handler 层 (Gin Controller + WebSocket Upgrade)
│   ├── service/         # Service 层 (业务逻辑)
│   ├── repo/            # Repo 层 (GORM 数据访问)
│   ├── model/           # 数据模型 (WsPacket / DanmakuMessage / StatsData / Like)
│   ├── ws/              # WebSocket 核心 (Manager / Client / Dispatcher / Router)
│   ├── consumer/        # Kafka 消费者 Handler (批量落盘 + 重试)
│   ├── config/          # 配置加载与校验 (Viper + YAML)
│   ├── infra/           # 基础设施 (Redis / Kafka / MySQL 初始化)
│   └── logger/          # Zap 日志 (dev 彩色 / prod JSON)
├── web/                 # 浏览器前端 (React + Vite)，见下文「前端」
├── config.default.yaml  # 默认配置层，随仓库提交
├── config.example.yaml  # 本地覆盖层模板
├── docker-compose.yaml  # 一键启动 Redis + MySQL + Zookeeper + Kafka
├── go.mod
└── go.sum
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

### 1. 启动基础设施

```bash
docker-compose up -d
```

将启动 Redis (6379)、MySQL (3306)、Zookeeper (2181)、Kafka (9092)。

### 2. 启动弹幕服务器

```bash
# 设置至少 32 字节的随机密钥。重启及多个实例必须使用同一份密钥。
# 也可以写进 config.yaml 的 server.jwt_secret，但环境变量优先级更高。
export JWT_SECRET="$(openssl rand -hex 32)"
go run ./cmd/server
```

默认配置已对齐上面 docker-compose 的端口与凭据，无需改动即可启动。需要覆盖时见下文「配置文件」。

### 3. 启动 Kafka 消费者（落盘服务）

```bash
go run ./cmd/consumer
```

### 4. 注册账号

```bash
curl -sS http://localhost:8080/api/v1/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"example-password-123"}'
```

用户名会转为小写，允许 3–50 位字母、数字和下划线；密码 8–72 字节。重名返回 409，
换个用户名即可。

### 5. 登录并保存 token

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

### 6. 连接客户端

```bash
# 交互式 CLI 客户端，自动读取上一步设置的 DANMAKU_TOKEN
go run ./cmd/client -room 1001

# 输入文字发送弹幕，输入 1 发送点赞
```

### 7. 压测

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

### 部署

前端不需要容器，也不需要额外的 nginx——目标机器上的全局 nginx 直接托管构建产物。
已经有反向代理了，再套一层 nginx 容器只会多一跳、多一个要维护的进程。

```bash
cd web

# 路径前缀是编译进产物的，必须在构建时指定
VITE_BASE=/danmaku/ npm run build

# 打成压缩包方便传到服务器
tar czf danmaku-web.tar.gz -C dist .
```

传到服务器后解到某个目录（下面以 `/srv/danmaku/web` 为例）：

```bash
sudo mkdir -p /srv/danmaku/web
sudo tar xzf danmaku-web.tar.gz -C /srv/danmaku/web
```

**`VITE_BASE` 决定产物里资源引用的路径**，构建成 `/danmaku/` 就只能挂在 `/danmaku/` 下，
反过来也一样。换前缀必须重新构建，改 nginx 配置是没用的。

### 接全局 nginx

下面是一份可以直接抄的完整配置。假设：域名 `example.com`，路径前缀 `/danmaku/`，
静态文件在 `/srv/danmaku/web`，后端容器名 `danmaku_server`，
全局 nginx 与它同在 `live-stream-danmaku-main_global-network`。

```nginx
# ── 放在 http 块里（和 server 平级）────────────────────────────────
# WebSocket 升级头：普通请求给 close，升级请求给 upgrade
map $http_upgrade $connection_upgrade {
    default upgrade;
    ''      close;
}

server {
    listen 443 ssl;
    server_name example.com;
    # ssl_certificate / ssl_certificate_key 按你的证书补全

    # Docker 内置 DNS。配合下面 proxy_pass 里的变量使用：这样 nginx 在
    # 「请求到达时」才解析上游，而不是启动时解析一次就把 IP 缓存住。
    #
    # 不这么写的话（直接 proxy_pass http://danmaku_server:8080/），后端容器
    # 没起来时 nginx 会拒绝启动或重载——而你这一台 nginx 代理着所有项目，
    # 一个项目的容器没起就把它整个拖下水，机器重启后尤其容易撞上。
    resolver 127.0.0.11 valid=10s ipv6=off;

    # ── 静态：直接读磁盘，不经过任何上游容器 ──────────────────────
    # alias 把 location 里的 /danmaku/ 换成 /srv/danmaku/web/：
    #   /danmaku/assets/x.js -> /srv/danmaku/web/assets/x.js
    location /danmaku/ {
        alias /srv/danmaku/web/;
        try_files $uri $uri/ /danmaku/index.html;
    }

    # 构建产物带内容哈希，可以长缓存
    location /danmaku/assets/ {
        alias /srv/danmaku/web/assets/;
        expires 1y;
        add_header Cache-Control "public, immutable";
    }

    # 裸前缀补斜杠，否则 /danmaku 会 404
    location = /danmaku {
        return 301 $scheme://$http_host/danmaku/;
    }

    # ── API ──────────────────────────────────────────────────────
    location /danmaku/api/ {
        set $danmaku_backend http://danmaku_server:8080;
        # 用了变量，nginx 就不会自动替换 location 前缀，得手动剥掉 /danmaku
        rewrite ^/danmaku(/api/.*)$ $1 break;
        proxy_pass $danmaku_backend$uri$is_args$args;

        proxy_http_version 1.1;
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }

    # ── WebSocket ────────────────────────────────────────────────
    location /danmaku/ws {
        set $danmaku_backend http://danmaku_server:8080;
        rewrite ^/danmaku(/ws)$ $1 break;
        proxy_pass $danmaku_backend$uri$is_args$args;

        proxy_http_version 1.1;
        # 协议升级的三个头，缺一不可
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        # 默认 60 秒的读超时会掐断闲置的长连接
        proxy_read_timeout 3600s;
        proxy_send_timeout 3600s;
    }

    # ── 下一个项目 ────────────────────────────────────────────────
    # location /other/ { alias /srv/other/web/; try_files $uri $uri/ /other/index.html; }
}
```

#### 三个容易踩的点

**`Host` 必须用 `$http_host`，不能省也不能换成 `$host`。**
后端用 Gorilla 的默认同源校验，拿 `Origin` 的 host 和请求的 `Host` 比对。nginx 的默认值
是 `$proxy_host`（也就是 `danmaku_server`），对不上就**握手被拒**，而浏览器只会报一个
笼统的连接失败，看不到原因。用 `$http_host` 而不是 `$host` 是因为后者会丢掉端口，
非 443 端口部署时同样对不上。

**重定向也要写 `$http_host`。** `return 301 /danmaku/` 这种相对写法，nginx 拼绝对地址时
用的是 `$host`，端口会丢，跳到错误的地址。

**上游用 `container_name`，不要用服务名。** `danmaku_server` 是 `docker-compose.yaml` 里
写死的容器名。**别用 `server` 这种服务名**——你的 nginx 同时接入所有项目的网络，
多个项目都会有叫 `server` 的服务，会撞。

#### 全局 nginx 接入本项目网络

```yaml
# 全局 nginx 自己的 compose
services:
  nginx:
    image: nginx:1.28-alpine
    volumes:
      - ./nginx.conf:/etc/nginx/conf.d/default.conf:ro
      # 关键：上面 alias 里的路径指的是「容器内」的路径，
      # 所以静态目录必须挂进 nginx 容器，光放在宿主机上是不够的。
      - /srv/danmaku/web:/srv/danmaku/web:ro
    networks:
      - danmaku
      # - 其他项目...

networks:
  danmaku:
    # 网络名是 <compose 项目名>_global-network，用 docker network ls 确认真实名字
    name: live-stream-danmaku-main_global-network
    external: true
```

`resolver 127.0.0.11` 是 Docker 内置 DNS，**只在容器里、且只在自定义网络（非默认 bridge）上有效**。
nginx 跑在宿主机上的话要换成宿主机的 DNS 地址；跑在默认 bridge 网络上的话容器名压根解析不了，
必须用自定义网络。

#### 静态目录的权限

nginx 的 worker 进程（通常是 `nginx` 或 `www-data`）要能读到 `/srv/danmaku/web`。
解包后确认一下：

```bash
sudo chmod -R a+rX /srv/danmaku/web
```

关键是路径上**每一级目录**对其他用户都有 `x`（可进入）权限，少一级就是 403——
这个报错不会告诉你是哪一级的问题，只能逐级 `namei -l /srv/danmaku/web/index.html` 检查。

---

## ⚙️ 配置文件

配置按三层叠加，后者覆盖前者：

| 层 | 文件 | 是否入库 |
|---|---|---|
| 默认层 | `config.default.yaml` | 是，所有键都有值；缺失则拒绝启动 |
| 覆盖层 | `config.yaml` | 否（已在 `.gitignore` 中），可以不存在 |
| 环境变量 | — | 优先级最高 |

覆盖层只需写要改的键，其余沿用默认层。从 `cp config.example.yaml config.yaml` 起步。
`-config` 指定覆盖层路径（默认 `config.yaml`），若显式指定却找不到文件会直接报错，
不会静默退回默认值；`-config-default` 可改默认层路径。两个路径都相对于进程的工作目录，
因此请在仓库根目录运行。

环境变量有两条通道：

- `JWT_SECRET` 与 `DANMAKU_TOKEN` 保持原有名字，分别对应 `server.jwt_secret` 与
  `client.token` / `benchmark.token`，优先级高于配置文件。
- 其余键可用 `DANMAKU_` 前缀加下划线路径覆盖，例如 `server.port` 对应 `DANMAKU_SERVER_PORT`。

四个入口都接受 `-config`。命令行 flag（`-port`、`-c`、`-r`、`-token` 等）是最高优先级，
且只有显式传入时才生效。

启动时会校验配置并在不合法时拒绝启动，包括 `ws.online_ttl` 必须大于两倍的
`ws.broadcast_interval`、各枚举字段取值合法、地址非空等。

### 连接与标识

| YAML 键 | 默认值 | 说明 |
|---|---|---|
| `log.env` | `dev` | `prod` 输出 JSON，其余输出彩色开发格式 |
| `server.port` | `"8080"` | HTTP 与 WebSocket 监听端口 |
| `server.jwt_secret` | `""` | 留空则由 `JWT_SECRET` 提供，长度不足 32 字节拒绝启动 |
| `mysql.host` / `.port` / `.user` / `.password` / `.database` / `.charset` | 对齐 docker-compose | 用于拼装 DSN |
| `mysql.max_open_conns` / `.max_idle_conns` / `.conn_max_lifetime` | `100` / `10` / `1h` | 连接池 |
| `redis.addr` / `.password` / `.db` / `.pool_size` | `127.0.0.1:6379` / 空 / `0` / `0` | `pool_size` 为 0 时用 go-redis 默认值 |
| `kafka.brokers` | `[127.0.0.1:9092]` | 生产者与消费者共用的唯一来源 |
| `kafka.topic` | `danmaku_save_topic` | 弹幕持久化主题 |
| `kafka.group_id` | `danmaku_group_v1` | 消费组，改它才会重放历史 |
| `client.port` / `.room` | `"8080"` / `"1001"` | CLI 客户端默认目标 |
| `benchmark.hosts` | `[localhost:8081, localhost:8082]` | 压测目标，按 Round-Robin 均摊 |

### 性能调优

| YAML 键 | 默认值 | 说明 |
|---|---|---|
| `ws.broadcast_interval` | `3s` | 统计广播与在线心跳上报间隔 |
| `ws.online_ttl` | `0` | 心跳 TTL。`0` 表示派生为 `2×broadcast_interval + 1s`（当前 7s）；显式填写时必须大于两倍间隔 |
| `ws.worker_count` | `100` | 广播 Worker 协程数 |
| `ws.broadcast_chan_size` | `1024` | Broadcast Channel 缓冲 |
| `ws.job_chan_size` | `1000` | Worker Job Channel 缓冲 |
| `ws.client_pool_cap` | `500` | sync.Pool 初始切片容量 |
| `ws.client_send_chan_size` | `4096` | 单客户端发送缓冲，写满则跳过该连接 |
| `ws.sub_ready_timeout` | `2s` | Redis 订阅就绪等待 |
| `ws.reconcile_interval` | `3s` | JWT 黑名单补查周期 |
| `kafka.producer.channel_buffer_size` | `16384` | Sarama Channel 缓冲 |
| `kafka.producer.required_acks` | `local` | `none` / `local` / `all` |
| `kafka.producer.compression` | `snappy` | `none` / `gzip` / `snappy` / `lz4` / `zstd` |
| `kafka.producer.flush_messages` | `50` | 批量消息数阈值 |
| `kafka.producer.flush_max_messages` | `200` | 批量上限，须不小于 `flush_messages` |
| `kafka.producer.flush_frequency` | `50ms` | 批量等待时间阈值 |
| `kafka.producer.flush_bytes` | `8192` | 批量字节阈值 |
| `kafka.consumer.offsets_initial` | `oldest` | `oldest` 从头消费 / `newest` 只消费新消息 |
| `kafka.consumer.fetch_default` | `5242880` | 单次拉取上限，5MB |
| `consumer.batch_size` | `1000` | 单次批量 INSERT 行数 |
| `consumer.flush_interval` | `2s` | DB 刷盘间隔 |
| `consumer.max_db_retries` | `3` | DB 写入重试次数 |
| `consumer.backoff` | `500ms` | 重试退避时间 |
| `consumer.channel_buffer` | `2000` | 消费者→Worker Channel 缓冲，即背压队列 |
| `consumer.retry_delay` | `1s` | Consume 循环出错后的重试间隔 |
| `benchmark.total_clients` / `.active_user_ratio` / `.message_interval` | `30000` / `0.001` / `1s` | 压测并发、发言者比例、发言间隔 |
| `benchmark.room_capacity` / `.ramp_up_speed` / `.report_interval` | `100000` / `1ms` / `10s` | 每房间人数、建连速度、报告周期 |
| `benchmark.kafka.total_messages` / `.goroutines` | `5000000` / `300` | Kafka 纯写入压测的消息数与并发度 |

以下参数仍是代码常量，不随环境变化，因此没有外部化：JWT 有效期（`auth.TokenTTL`）、
Redis 单命令超时（`infra.RedisCancelTimeout`）、JWT 黑名单超时（`auth.blacklistTimeout`）。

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

---

## 🔑 认证接口

注册与登录的操作步骤见上文「快速开始」的第 4、5 步，这里只列接口和约束。

| 方法 | 地址 | 说明 |
|---|---|---|
| POST | `/api/v1/auth/register` | 注册，重名返回 409 |
| POST | `/api/v1/auth/login` | 登录，返回 access_token、token_type、expires_in 和用户信息 |
| POST | `/api/v1/auth/logout` | 撤销当前 JWT，成功或重复注销返回 204 |
| GET | `/api/v1/users/me` | 携带 Bearer Token 获取当前用户 |
| GET | `/ws?room=1001` | WebSocket 握手必须携带 Bearer Token |

密码用 bcrypt 保存，接口不返回密码或哈希。错误密码和不存在的用户统一返回 401，
以免暴露用户名是否存在。缺少 `JWT_SECRET` 或长度不足 32 字节时服务拒绝启动。

注销只撤销当前这一张 token，同一用户其他登录签发的 token 不受影响：

```bash
curl -i -X POST http://localhost:8080/api/v1/auth/logout \
  -H "Authorization: Bearer $DANMAKU_TOKEN"

# 再用同一张 token 访问受保护接口，应返回 401
curl -i http://localhost:8080/api/v1/users/me \
  -H "Authorization: Bearer $DANMAKU_TOKEN"
```

客户端与 WebSocket benchmark 从 `DANMAKU_TOKEN` 读取 token，也支持 `-token`；
Kafka 压测直接访问 Kafka，不需要 JWT。

浏览器原生 WebSocket API 无法设置 Authorization 请求头，因此额外支持用
`Sec-WebSocket-Protocol` 携带 token：前端 `new WebSocket(url, ['bearer', token])`，
服务端从同名请求头读取并**在握手响应里回显 `bearer`**（不回显浏览器会主动断开）。
两条路径共用同一套验签、黑名单与用户校验。HTTP 接口仍只接受 Authorization 头。

注意 token 出现在子协议头里，可能进入网关或代理的访问日志，其暴露面与 URL 参数类似；
接入真实网关前建议改用一次性短期票据。部署时使用 HTTPS/WSS。
