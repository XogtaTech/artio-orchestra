import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": {
        // tools/demo-up.sh forwards a fully wired Master to this port;
        // ARTIO_ORCHESTRA_API points the console at a master elsewhere.
        target: process.env.ARTIO_ORCHESTRA_API ?? "http://localhost:8080",
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, ""),
      },
    },
  },
  test: {
    environment: "jsdom",
    setupFiles: "./src/test/setup.ts",
  },
});