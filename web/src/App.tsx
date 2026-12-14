import { useCallback, useEffect, useRef, useState } from 'react'
import { Composer } from './components/Composer'
import { DemoNotice } from './components/DemoNotice'
import { EntryPanel } from './components/EntryPanel'
import { Osd } from './components/Osd'
import { RateStrip } from './components/RateStrip'
import { Stage } from './components/Stage'
import { Telemetry } from './components/Telemetry'
import { useRoom } from './hooks/useRoom'
import { useSession, type Session } from './hooks/useSession'
import type { DanmakuStage } from './lib/danmakuStage'
import type { DanmakuMessage } from './lib/protocol'
import { telemetry } from './lib/telemetry'

/** 提示语停留的时长，过后自动消失，避免界面上留着过期的状态。 */
const NOTICE_MS = 6000

export default function App() {
  const { session, signIn, signOut } = useSession()
  const [room, setRoom] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)
  const [showMessages, setShowMessages] = useState(true)
  const [sweepId, setSweepId] = useState(0)

  const stageRef = useRef<DanmakuStage | null>(null)
  const sessionRef = useRef(session)
  sessionRef.current = session

  const handleStage = useCallback((stage: DanmakuStage | null) => {
    stageRef.current = stage
  }, [])

  const handleDrop = useCallback(() => telemetry.bump('dropped'), [])

  const handleDanmaku = useCallback((message: DanmakuMessage) => {
    telemetry.bump('received')
    // 自己的弹幕要和别人的区分开，靠服务端补的 user_id 判断，不信客户端。
    const own = message.user_id === sessionRef.current?.user.id
    stageRef.current?.push(message.content, own)
    if (own) {
      const stamped = Date.parse(message.send_time)
      if (!Number.isNaN(stamped)) telemetry.recordLatency(Date.now() - stamped)
    }
  }, [])

  const { status, detail, stats, connection } = useRoom({
    room,
    token: session?.token ?? null,
    onDanmaku: handleDanmaku,
  })

  const live = room !== null && status === 'live'

  // 每次成功上播重放一次同步扫描。重连也算——画面重新锁上信号。
  useEffect(() => {
    if (status === 'live') setSweepId((count) => count + 1)
  }, [status])

  // token 失效时退回入口并说明原因，而不是停在一个永远连不上的房间里。
  useEffect(() => {
    if (status !== 'unauthorized') return
    setRoom(null)
    signOut()
    setNotice(detail ?? '登录已失效，重新登录后再进入房间')
  }, [status, detail, signOut])

  useEffect(() => {
    if (room === null) stageRef.current?.clear()
  }, [room])

  useEffect(() => {
    if (!notice) return
    const timer = window.setTimeout(() => setNotice(null), NOTICE_MS)
    return () => window.clearTimeout(timer)
  }, [notice])

  const enterRoom = useCallback(
    (next: Session, target: string) => {
      signIn(next)
      telemetry.reset()
      setNotice(null)
      setShowMessages(true)
      setRoom(target)
    },
    [signIn],
  )

  const leaveRoom = useCallback(() => {
    setRoom(null)
    telemetry.reset()
    setNotice(null)
  }, [])

  if (!room || !session) {
    return <EntryPanel session={session} notice={notice} onEnter={enterRoom} onSignOut={signOut} />
  }

  return (
    <main className="room">
      <Stage live={live} showMessages={showMessages} sweepId={sweepId} onStage={handleStage} onDrop={handleDrop}>
        <Osd room={room} username={session.user.username} status={status} detail={detail}
          stats={stats} onLeave={leaveRoom} showMessages={showMessages}
          onToggleMessages={() => setShowMessages(value => !value)} />
      </Stage>
      <section className="console" aria-label="互动区">
        <div className="measurements">
          <RateStrip />
          <Telemetry notice={notice} />
        </div>
        <Composer connection={connection} onBlocked={setNotice} />
        <DemoNotice inRoom />
      </section>
    </main>
  )
}
