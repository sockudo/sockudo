import { defineConfig } from "vite";

export default defineConfig({
  build: {
    emptyOutDir: false,
    lib: {
      entry: "src/framework-svelte/index.ts",
      formats: ["es"],
      fileName: () => "svelte.mjs",
    },
    outDir: "dist/web",
    sourcemap: true,
    minify: false,
  },
});
