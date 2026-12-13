import type { ReactNode } from 'react'
import type { DanmakuStage } from '../lib/danmakuStage'
import { DanmakuLayer } from './DanmakuLayer'

interface Props {
  showMessages: boolean
  live: boolean
  /** 每次重新上播递增，用来重放一次同步扫描。 */
  sweepId: number
  onStage: (stage: DanmakuStage | null) => void
  onDrop: () => void
  children: ReactNode
}

export function Stage({ live, sweepId, onStage, onDrop, children, showMessages }: Props) {
  return (
    <div className="stage" data-live={live} data-messages={showMessages}>
      {live ? <div className="stage__sweep" key={sweepId} aria-hidden="true" /> : null}
      <DanmakuLayer onStage={onStage} onDrop={onDrop} />
      {children}
    </div>
  )
}
