import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// The FastAPI server serves the production build at /app (see Simulator.py). During development,
// `npm run dev` proxies the API to a simulator started separately with `python Simulator/Simulator.py`.
const API = process.env.SIM_API ?? 'http://127.0.0.1:8000';

export default defineConfig({
  base: '/app/',
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/api': { target: API, changeOrigin: false },
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    chunkSizeWarningLimit: 1200,
  },
});
