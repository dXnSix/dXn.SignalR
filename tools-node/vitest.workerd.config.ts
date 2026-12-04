import { defineWorkersConfig } from "@cloudflare/vitest-pool-workers/config";

export default defineWorkersConfig({
  test: {
    include: ["workerd/**/*.test.ts"],
    poolOptions: {
      workers: {
        wrangler: {
          configPath: "../tests/cloudflare-fixture/wrangler.toml",
        },
      },
    },
  },
});
