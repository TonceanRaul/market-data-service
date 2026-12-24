import { defineConfig } from 'vite';

// `npm run dev` shows the service from Docker Compose. For the deployed one, set API_ORIGIN to the site's URL.
export default defineConfig({
  server: {
    proxy: { '/api': { target: process.env.API_ORIGIN ?? 'http://localhost:9100', changeOrigin: true } },
  },
});
