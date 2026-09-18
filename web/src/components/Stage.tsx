import type { ReactNode } from 'react'
import type { DanmakuStage } from '../lib/danmakuStage'
import { DanmakuLayer } from './DanmakuLayer'
import { TestPattern } from './TestPattern'

interface Props {
  /** 已连上房间、正在收弹幕。为 false 时舞台上显示测试卡。 */
  live: boolean
  /** 每次重新上播递增，用来重放一次同步扫描。 */
  sweepId: number
  onStage: (stage: DanmakuStage | null) => void
  onDrop: () => void
  children: ReactNode
}

/**
 * 舞台：整个视口里"画面"的那部分，也是界面中最深的一块。
 *
 * 空闲和未连上时显示测试卡；连上后测试卡淡出，弹幕成为画面上唯一的光。
 * 从"没信号"到"有信号"的切换是整个界面唯一一次编排过的动效。
 */
export function Stage({ live, sweepId, onStage, onDrop, children }: Props) {
  return (
    <div className="stage" data-live={live}>
      <TestPattern />
      {live ? <div className="stage__sweep" key={sweepId} aria-hidden="true" /> : null}
      <DanmakuLayer onStage={onStage} onDrop={onDrop} />
      {children}
    </div>
  )
}
