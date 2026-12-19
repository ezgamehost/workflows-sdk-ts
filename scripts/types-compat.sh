#!/usr/bin/env bash
# Type-checks a consumer of the packed package with older TypeScript versions, without
# skipLibCheck, under bundler and node16 resolution: the published .d.ts files must not need
# TypeScript 6 (for example generic Uint8Array<ArrayBuffer>).
#   scripts/types-compat.sh [typescript versions…]   (default: 5.4.5 5.6.3)
set -euo pipefail
root=$(pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
npm pack --silent --pack-destination "$work" >/dev/null
tarball=$(ls "$work"/*.tgz)
cd "$work"
cat > package.json <<JSON
{ "name": "consumer", "private": true, "type": "module" }
JSON
cat > consumer.ts <<'TS'
import { Client, NonRetriableError, serve, workflow, transformLake, type LakeSealed, type Run, type Workflow } from "@ezghcloud/workflows"
import { decodeSecret, sign, verify, type Invocation } from "@ezghcloud/workflows/protocol"
const wf: Workflow<{ n: number }, number> = workflow("w", async ({ input, step }) => (await step.run("s", ({ signal }) => (signal.aborted ? 0 : (input as { n: number }).n))) as number)
export const handler: (req: Request) => Promise<Response> = serve({ workflows: [wf], signingSecrets: [undefined] })
export const key: Uint8Array = decodeSecret("whsec_AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA")
export const signed: Promise<string> = sign([key], new Date(), new Uint8Array(0))
export const checked: Promise<void> = verify("", [key], new Uint8Array(0), new Date())
export const client = new Client({ apiKey: "k", organizationId: "o", projectId: "p" })
export const run: Promise<Run> = client.get("r")
export type I = Invocation
export const e = new NonRetriableError("x")
export const transform: Workflow<unknown, LakeSealed> = workflow("copy", async ctx =>
  transformLake(ctx, "copy", { apiKey: "bot" }, async (client, writer) => {
    for await (const { data, part } of await client.openInput("clean")) {
      const bytes: Uint8Array = data
      await writer.writePart(bytes, part.rows)
    }
  })
)
TS
npm install --silent --no-audit --no-fund "$tarball" >/dev/null
for v in "${@:-5.4.5 5.6.3}"; do
  for v1 in $v; do
    for mode in "bundler esnext" "node16 node16"; do
      set -- $mode
      echo "typescript $v1, moduleResolution $1"
      npx --yes -p "typescript@$v1" tsc --noEmit --strict --target es2022 --lib es2022,dom \
        --module "$2" --moduleResolution "$1" consumer.ts
    done
  done
done
echo "types-compat: ok"
