import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import path from "node:path";

// In production the bundle is served by the Go binary under /_static/, which
// the server rewrites in index.html when Habitat runs behind a path prefix.
// URLs inside CSS and JS stay relative, so fonts and chunks resolve from
// wherever the bundle is served.
export default defineConfig(({ mode }) => ({
  base: mode === "production" ? "/_static/" : "/",
  plugins: [react()],
  resolve: {
    alias: {
      "@": path.resolve(__dirname, "./src"),
    },
  },
  experimental: {
    renderBuiltUrl(_filename, { hostType }) {
      if (hostType === "js" || hostType === "css") {
        return { relative: true };
      }
      return undefined;
    },
  },
  server: {
    host: "127.0.0.1",
    port: 7891,
    proxy: {
      "/api": { target: "http://127.0.0.1:7890", changeOrigin: true },
    },
  },
  build: {
    outDir: "../internal/web/dist",
    emptyOutDir: true,
    assetsInlineLimit: 0,
    chunkSizeWarningLimit: 900,
    rolldownOptions: {
      output: {
        entryFileNames: "assets/[name]-[hash].js",
        chunkFileNames: "assets/[name]-[hash].js",
        assetFileNames: "assets/[name]-[hash][extname]",
      },
    },
  },
}));
