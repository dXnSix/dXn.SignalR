import { defineConfig } from "vitest/config";
import { cloudflareTest } from "@cloudflare/vitest-plugin";

export default defineConfig({
  plugins: [
    cloudflareTest({
      wrangler: {
        configPath: "../tests/cloudflare-fixture/wrangler.toml",
      },
    }),
  ],
  test: {
    include: ["workerd/**/*.test.ts"],
  },
});
