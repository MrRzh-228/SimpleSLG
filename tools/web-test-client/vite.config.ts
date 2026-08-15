import { defineConfig } from "vite";

const gateway = "http://127.0.0.1:8080";

// 本地开发服务器代转 HTTP 与 WebSocket，浏览器始终以同源方式访问，服务端无需为调试工具放开 CORS。
export default defineConfig({
  server: {
    host: "127.0.0.1",
    port: 5173,
    strictPort: true,
    proxy: {
      "/v1": { target: gateway, changeOrigin: true, ws: true },
      "/health": { target: gateway, changeOrigin: true },
    },
  },
  preview: {
    host: "127.0.0.1",
    port: 5173,
    strictPort: true,
    proxy: {
      "/v1": { target: gateway, changeOrigin: true, ws: true },
      "/health": { target: gateway, changeOrigin: true },
    },
  },
});
