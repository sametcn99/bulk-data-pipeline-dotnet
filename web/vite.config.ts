import react from '@vitejs/plugin-react';
import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vite';

export default defineConfig({
  root: fileURLToPath(new URL('.', import.meta.url)),
  plugins: [react()],
  build: {
    outDir: '../src/BulkDataPipeline.Api/wwwroot',
    emptyOutDir: true,
  },
  server: {
    host: '127.0.0.1',
    port: 5173,
    strictPort: true,
    proxy: {
      '^/api(?:/|$)': {
        target: `http://127.0.0.1:${process.env.API_PORT || process.env.PORT || '3001'}`,
        changeOrigin: true,
      },
    },
  },
});
