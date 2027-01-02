import path from 'node:path';
import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig, loadEnv } from 'vite';

export default defineConfig(({ command, mode }) => {
  const appDir = path.resolve(__dirname, '..');
  const env = loadEnv(mode, appDir, ['VITE_']);
  const proxyTarget = env.VITE_GRIDTWIN_API_PROXY_TARGET || 'http://127.0.0.1:9100';

  return {
    envDir: appDir,
    envPrefix: ['VITE_'],
    plugins: [react(), tailwindcss()],
    resolve: {
      alias: {
        '@': path.resolve(__dirname, './src'),
      },
    },
    server:
      command === 'serve'
        ? {
            port: 5175,
            strictPort: true,
            proxy: {
              '/twin': {
                target: proxyTarget,
                changeOrigin: true,
              },
              '/health': {
                target: proxyTarget,
                changeOrigin: true,
              },
            },
          }
        : undefined,
  };
});
