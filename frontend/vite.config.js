/**
 * frontend/vite.config.js
 *
 * Vite build and dev-server configuration for the EDOP React frontend.
 * Pins the dev server to port 5173 to match the CORS allow-list configured
 * in every backend service.
 */
import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
  },
});
