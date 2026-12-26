import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
import { fileURLToPath } from 'node:url';

export default defineConfig({
  plugins: [react()],
  base: '/',
  build: {
    outDir: fileURLToPath(
      new URL('../src/main/resources/workbench', import.meta.url)
    ),
    emptyOutDir: true,
    sourcemap: false,
  },
  server: {
    port: 5173,
    proxy: {
      '/api': 'http://127.0.0.1:8081',
      '/health': 'http://127.0.0.1:8081',
      '/metrics': 'http://127.0.0.1:8081',
    },
  },
});
