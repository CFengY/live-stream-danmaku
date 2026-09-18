/**
 * SMPTE 彩条测试卡。
 *
 * 这是"无信号"的通用图像——监视器上没有画面时显示的东西。用在未入场状态：
 * 房间还没接上，屏幕上就是这张卡。它同时给了界面一点颜色，但压得很暗，
 * 只是氛围，不抢前景的表单。
 *
 * 几何按 SMPTE ECR 1-1978 的经典排布：上部 75% 彩条，中部反序条，
 * 下部 -I / 白 / +Q / 黑 加 PLUGE。
 */
const BARS = [
  'rgb(191 191 191)', // 灰
  'rgb(191 191 0)', // 黄
  'rgb(0 191 191)', // 青
  'rgb(0 191 0)', // 绿
  'rgb(191 0 191)', // 品红
  'rgb(191 0 0)', // 红
  'rgb(0 0 191)', // 蓝
]

const REVERSE = [
  'rgb(0 0 191)',
  'rgb(19 19 19)',
  'rgb(191 0 191)',
  'rgb(19 19 19)',
  'rgb(0 191 191)',
  'rgb(19 19 19)',
  'rgb(191 191 191)',
]

const FOOTER = [
  { color: 'rgb(0 33 76)', flex: 1 }, // -I
  { color: 'rgb(255 255 255)', flex: 1 }, // 100% 白
  { color: 'rgb(50 0 106)', flex: 1 }, // +Q
  { color: 'rgb(19 19 19)', flex: 1 }, // 黑
]

export function TestPattern() {
  return (
    <div className="testpattern" aria-hidden="true">
      <div className="testpattern__bars">
        {BARS.map((color) => (
          <span key={color} style={{ background: color }} />
        ))}
      </div>
      <div className="testpattern__reverse">
        {REVERSE.map((color, index) => (
          <span key={`${color}-${index}`} style={{ background: color }} />
        ))}
      </div>
      <div className="testpattern__footer">
        {FOOTER.map((block) => (
          <span key={block.color} style={{ background: block.color, flex: block.flex }} />
        ))}
        {/* PLUGE：三档近黑，用来校准监视器的黑电平 */}
        <span className="testpattern__pluge">
          <span style={{ background: 'rgb(9 9 9)' }} />
          <span style={{ background: 'rgb(19 19 19)' }} />
          <span style={{ background: 'rgb(29 29 29)' }} />
        </span>
      </div>
    </div>
  )
}
