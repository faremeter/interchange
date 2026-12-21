import path from "path";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defaultClientConditions, defineConfig } from "vite";

// ADMIN_UI_HUB_ORIGIN points the dev and preview proxies at the hub.
// bin/dev.ts sets it from the hub's PORT, and the e2e harness sets it
// to a per-run hub. Both launchers set it explicitly, so a stale value
// in the shell does not reach them.
const hubOrigin = process.env["ADMIN_UI_HUB_ORIGIN"] ?? "http://localhost:3000";

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: {
    // Resolve @intx/* to TypeScript source via the intx-src exports
    // condition; admin-ui is bundled from source and no dist exists in
    // the repo. Setting resolve.conditions replaces vite's defaults, so
    // spread them back in to keep vite's mode-aware development/production
    // resolution for every other dependency.
    conditions: ["intx-src", ...defaultClientConditions],
    alias: {
      "@": path.resolve(__dirname, "./src"),
    },
  },
  server: {
    port: 5173,
    proxy: {
      "/api": {
        target: hubOrigin,
        changeOrigin: true,
        headers: { origin: hubOrigin },
      },
      "/ws": {
        target: hubOrigin,
        ws: true,
      },
    },
  },
  preview: {
    proxy: {
      "/api": {
        target: hubOrigin,
        changeOrigin: true,
        headers: { origin: hubOrigin },
      },
    },
  },
});
