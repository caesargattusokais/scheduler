import tailwindcss from '@tailwindcss/vite';
import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// 后端代理目标可经 API_TARGET 覆盖(默认 8080);本地多项目共存时 8080 被占,可用 API_TARGET=http://localhost:18080 npm run dev
const apiTarget = process.env.API_TARGET ?? 'http://localhost:8080';

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: { port: 5173, proxy: { '/api': apiTarget, '/actuator': apiTarget } },
});