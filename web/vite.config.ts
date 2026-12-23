import { defineConfig, loadEnv } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';

function parsePort(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const n = Number(raw);
  return Number.isInteger(n) && n >= 1 && n <= 65535 ? n : fallback;
}

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, '.', 'VITE_');
  const port = parsePort(env.VITE_WEB_PORT, 5173);
  const bridgeURL = env.VITE_BRIDGE_URL || 'http://127.0.0.1:8081';

  return {
    plugins: [react(), tailwindcss()],
    server: {
      host: '127.0.0.1',
      port,
      strictPort: true,
      proxy: {
        '/api': {
          target: bridgeURL,
          changeOrigin: true,
        },
        '/healthz': {
          target: bridgeURL,
          changeOrigin: true,
        },
      },
    },
  };
});
