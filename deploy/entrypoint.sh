#!/bin/sh
#
# 一个镜像装三个角色，第一个参数选角色，其余参数原样传给对应的二进制。
#
#   docker run --rm danmaku:local server
#   docker run --rm danmaku:local consumer
#   docker run --rm -it danmaku:local client -room 1001
#
# 配置文件路径相对于工作目录（/app），所以要在 /app 下运行——
# 镜像里已经放了 config.default.yaml；本地覆盖层由 compose 挂到 /app/config.yaml。

set -eu

# 没有显式指定角色时用它。compose 里每个服务各自设了这个变量。
role="${DANMAKU_ROLE:-server}"

case "${1:-}" in
  server | consumer | client)
    role="$1"
    shift
    ;;
  "" | -*)
    # 两种情况都回退到 DANMAKU_ROLE，把参数原样交给那个角色：
    #   1. 没给任何参数，用默认角色；
    #   2. 第一个参数是 flag。docker compose run 会用命令行里的参数覆盖
    #      服务的 command，角色名因此丢失——`docker compose run client -room 1001`
    #      进来的是 `-room 1001`，靠 DANMAKU_ROLE=client 才能补回角色。
    ;;
  *)
    # 其它命令直接执行，方便进容器排查：
    #   docker run --rm -it danmaku:local sh
    exec "$@"
    ;;
esac

exec "/app/$role" "$@"
