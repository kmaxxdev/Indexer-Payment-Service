import { defineConfig } from 'vite';
import solid from 'vite-plugin-solid';
import tailwindcss from '@tailwindcss/vite';

// vite.config runs in Node; declared here so the app's tsconfig needs no @types/node.
declare const process: { env: Record<string, string | undefined> };
const api = process.env.HUB_API_URL ?? 'http://127.0.0.1:8080';

export default defineConfig({
  // relative asset URLs: the panel server writes the real base (/ or /<mask>/) into index.html as <base href>
  base: './',
  plugins: [solid(), tailwindcss()],
  server: { port: 5173, proxy: { '/api': { target: api, changeOrigin: false } } },
  preview: { port: 4173, proxy: { '/api': { target: api, changeOrigin: false } } },
  build: { outDir: 'dist', emptyOutDir: true, target: 'es2022' },
});
