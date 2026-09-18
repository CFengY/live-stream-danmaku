import { useEffect, useRef, useState } from 'react'
import { RoomConnection, type RoomStatus } from '../api/room'
import type { DanmakuMessage, StatsData } from '../lib/protocol'
import { telemetry } from '../lib/telemetry'

export interface UseRoomOptions {
  room: string | null
  token: string | null
  onDanmaku: (message: DanmakuMessage) => void
}

export interface UseRoomResult {
  status: RoomStatus
  /** 状态补充说明，例如"第 3 次重连"。 */
  detail: string | undefined
  stats: StatsData
  connection: RoomConnection | null
}

/**
 * 维护一个房间连接的生命周期。
 *
 * onDanmaku 放进 ref 而不是作为依赖：它每次都可能是新的函数身份，
 * 直接依赖会让连接在每次渲染后被拆掉重建。
 */
export function useRoom({ room, token, onDanmaku }: UseRoomOptions): UseRoomResult {
  const onDanmakuRef = useRef(onDanmaku)
  onDanmakuRef.current = onDanmaku

  const [status, setStatus] = useState<RoomStatus>('closed')
  const [detail, setDetail] = useState<string | undefined>(undefined)
  const [stats, setStats] = useState<StatsData>({ online: 0, likes: 0 })
  const [connection, setConnection] = useState<RoomConnection | null>(null)

  useEffect(() => {
    if (!room || !token) {
      setStatus('closed')
      setConnection(null)
      return
    }

    const conn = new RoomConnection(room, token, {
      onDanmaku: (message) => onDanmakuRef.current(message),
      onStats: setStats,
      onStatus: (next, why) => {
        setStatus(next)
        setDetail(why)
        if (next === 'reconnecting') telemetry.bump('reconnects')
      },
      onSent: () => telemetry.bump('sent'),
    })

    setStats({ online: 0, likes: 0 })
    setConnection(conn)
    conn.start()

    return () => {
      conn.close()
      setConnection(null)
    }
  }, [room, token])

  return { status, detail, stats, connection }
}
