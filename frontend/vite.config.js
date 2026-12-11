import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// `npm run build` writes into the broker's classpath, so every broker serves
// the console on its HTTP port. `npm run dev` proxies the API to broker-1.
export default defineConfig({
  plugins: [react()],
  base: './',
  build: {
    outDir: '../src/main/resources/web',
    emptyOutDir: true,
  },
  server: {
    port: 5173,
    proxy: {
      '/api': process.env.BLACKBOX_API || 'http://localhost:8081',
    },
  },
});
