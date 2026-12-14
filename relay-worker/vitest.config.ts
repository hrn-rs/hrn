import { cloudflareTest } from "@cloudflare/vitest-pool-workers";
import { defineConfig } from "vitest/config";
import vectors from "../crates/edge/e2ee/tests/vectors/pq-e2ee-v1.json" with { type: "json" };

export default defineConfig({
  plugins: [
    cloudflareTest({
      wrangler: { configPath: "./wrangler.toml" },
      miniflare: { bindings: { HRN_RELAY_TOKEN: vectors.V6[0].op_token } },
    }),
  ],
});
