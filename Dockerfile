# 一个镜像装三个角色：server / consumer / client。
#
# 跑哪个由第一个参数决定，分发逻辑在 deploy/entrypoint.sh：
#
#   docker run --rm -p 8080:8080 -e JWT_SECRET=... danmaku:local server
#   docker run --rm danmaku:local consumer
#   docker run --rm -it danmaku:local client -room 1001
#
# 实际使用一般走 docker compose，见 docker-compose.yaml。

# ── 可调参数 ──────────────────────────────────────────────────────────
# 目标平台与对应的 Go 架构，两者必须一致。
# 构建机是 arm64 时，默认的 docker build 会产出 arm64 镜像，而部署目标是
# x86_64 服务器，所以这里钉死成 amd64。
# 本机构建 arm64 镜像自测时：--build-arg TARGET_PLATFORM=linux/arm64 --build-arg TARGET_ARCH=arm64
ARG TARGET_PLATFORM=linux/amd64
ARG TARGET_ARCH=amd64

# 基础镜像。Docker Hub 不可达时可以指向镜像加速器：
#   docker build --build-arg GO_IMAGE=docker.m.daocloud.io/library/golang:1.27-alpine .
# 构建镜像的 Go 版本不低于 go.mod 里要求的即可。
ARG GO_IMAGE=golang:1.27-alpine
ARG RUNTIME_IMAGE=alpine:3.20

# Go 模块代理。proxy.golang.org 在部分网络下不可达，默认走国内源；
#   docker build --build-arg GOPROXY=https://proxy.golang.org,direct .
ARG GOPROXY=https://goproxy.cn,direct

# ── 构建阶段 ──────────────────────────────────────────────────────────
# 这一阶段跑在构建机的原生架构上（BUILDPLATFORM），不经过指令翻译，编译快得多。
# Go 交叉编译本身是原生的，所以直接产出目标架构的二进制。
FROM --platform=${BUILDPLATFORM} ${GO_IMAGE} AS builder

ARG GOPROXY
ARG TARGET_ARCH
ENV GOPROXY=${GOPROXY}

WORKDIR /src

# 先只拷依赖清单：只要 go.mod / go.sum 没变，这一层就命中缓存，
# 之后改业务代码不会重新下载一遍依赖。
COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/

# CGO_ENABLED=0 产出静态二进制，运行阶段才能用 alpine 而不是 glibc 镜像。
# -trimpath 去掉构建机的绝对路径，-s -w 去掉符号表和调试信息。
# GOARCH 必须和下面运行阶段的平台一致，否则二进制进去了也跑不起来。
RUN mkdir -p /out && \
    CGO_ENABLED=0 GOOS=linux GOARCH=${TARGET_ARCH} go build -trimpath -ldflags="-s -w" -o /out/ \
        ./cmd/server ./cmd/consumer ./cmd/client

# ── 运行阶段 ──────────────────────────────────────────────────────────
# 这里才切到目标平台：基础镜像和二进制必须是同一架构。
FROM --platform=${TARGET_PLATFORM} ${RUNTIME_IMAGE}

WORKDIR /app

# tzdata：DSN 里是 loc=Local，缺时区数据时容器只能按 UTC 解释时间戳。
# ca-certificates：留给将来接 HTTPS 上游用。
RUN apk add --no-cache tzdata ca-certificates && \
    adduser -D -u 10001 danmaku

COPY --from=builder /out/ /app/
# 默认配置层必须进镜像：少了它 config.Load 会直接让进程拒绝启动。
COPY config.default.yaml /app/
COPY deploy/entrypoint.sh /usr/local/bin/entrypoint
RUN chmod +x /usr/local/bin/entrypoint

# 镜像里没有任何需要写权限的东西，不用 root 跑。
USER danmaku

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/entrypoint"]

# 默认角色。compose 里每个服务会各自覆盖这个变量；CMD 是给裸 docker run 用的。
ENV DANMAKU_ROLE=server
CMD ["server"]
