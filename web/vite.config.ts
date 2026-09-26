import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// 后端地址可用 DANMAKU_BACKEND 覆盖，默认对应 config.default.yaml 里的 8080。
const backend = process.env.DANMAKU_BACKEND ?? 'http://127.0.0.1:8080'
const backendWS = backend.replace(/^http/, 'ws')

// 部署路径前缀。挂在全局 nginx 的子路径下时（如 /danmaku/）必须设置，
// 否则构建产物里的资源路径会是 /assets/...，在子路径下全部 404。
//
//   VITE_BASE=/danmaku/ npm run build
//
// 本地开发不设置，保持根路径，行为和以前一致。构建后的值由 Vite 注入到
// import.meta.env.BASE_URL，代码里的请求路径都基于它拼接。
const base = process.env.VITE_BASE ?? '/'
if (!base.startsWith('/') || !base.endsWith('/')) {
  throw new Error(`VITE_BASE 必须以 / 开头并以 / 结尾，当前为 ${base}`)
}

// 开发服务器要把带前缀的请求剥掉前缀再转给后端。
// base 为 '/' 时前缀就是 '/api'、'/ws'，strip 退化成恒等变换。
const stripBase = (path: string) => (base === '/' ? path : path.slice(base.length - 1))

export default defineConfig({
  base,
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      // 代理让浏览器看到的是同源请求，这样 REST 不需要 CORS、
      // WebSocket 也能通过服务端的同源校验。
      //
      // changeOrigin 必须保持 false：Gorilla 的默认 CheckOrigin 会比较
      // Origin 头与 Host 头，改成 true 会让 Host 变成后端地址而与 Origin 不符，
      // 握手会被拒绝。
      [`${base}api`]: { target: backend, changeOrigin: false, rewrite: stripBase },
      [`${base}ws`]: { target: backendWS, ws: true, changeOrigin: false, rewrite: stripBase },
    },
  },
})
