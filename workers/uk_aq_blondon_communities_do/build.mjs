import { build } from "esbuild";
import { fileURLToPath } from "node:url";

const directory = fileURLToPath(new URL(".", import.meta.url));
const packages = fileURLToPath(new URL("node_modules/", import.meta.url));
const optionalOutput = process.argv[2] ?? new URL("node_modules/.cache/communities-worker.mjs", import.meta.url);
await build({
  absWorkingDir: directory,
  entryPoints: ["worker.ts"],
  outfile: optionalOutput instanceof URL ? fileURLToPath(optionalOutput) : optionalOutput,
  bundle: true,
  format: "esm",
  platform: "browser",
  target: "es2022",
  conditions: ["workerd", "worker"],
  external: ["cloudflare:*", "node:*"],
  plugins: [{
    name: "communities-runtime-imports",
    setup(builder) {
      builder.onResolve({ filter: /^(npm:postgres@3\.4\.7|https:\/\/esm\.sh\/@supabase\/supabase-js@2\.49\.8)$/ }, (args) =>
        builder.resolve(args.path.startsWith("npm:") ? "postgres" : "@supabase/supabase-js", {
          kind: args.kind,
          resolveDir: directory,
        }));
    },
  }],
  nodePaths: [packages],
  inject: ["runtime.ts"],
  legalComments: "none",
  logLevel: "silent",
});
