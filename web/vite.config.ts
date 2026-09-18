import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// 后端地址可用 DANMAKU_BACKEND 覆盖，默认对应 config.default.yaml 里的 8080。
const backend = process.env.DANMAKU_BACKEND ?? 'http://127.0.0.1:8080'
const backendWS = backend.replace(/^http/, 'ws')

export default defineConfig({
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
      '/api': { target: backend, changeOrigin: false },
      '/ws': { target: backendWS, ws: true, changeOrigin: false },
    },
  },
})
