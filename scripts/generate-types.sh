#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

go run ./cmd/openapi -out "$work"

rm -rf clients/python/synapse_events clients/typescript
mkdir -p clients/python/synapse_events clients/typescript
touch clients/python/synapse_events/__init__.py clients/python/synapse_events/py.typed

for dir in "$work"/*/; do
    tenant=$(basename "$dir")
    uvx --from datamodel-code-generator==0.54.1 --with black==26.10.1 --with isort==8.0.1 datamodel-codegen \
        --input "$dir/openapi.json" --input-file-type openapi --openapi-scopes schemas \
        --output-model-type typing.TypedDict --target-python-version 3.11 \
        --use-title-as-name --no-use-closed-typed-dict --disable-timestamp --disable-future-imports --formatters black isort \
        --output "clients/python/synapse_events/$tenant.py"
done

# NODE_PATH lets the script require the packages npm exec installed.
npm exec --yes --package=openapi-typescript@7.4.4 --package=typescript@5.8.3 -- \
    sh -c 'NODE_PATH="$(dirname "$(dirname "$(command -v openapi-typescript)")")" node scripts/openapi-typescript.cjs "$1" clients/typescript/index.d.ts' _ "$work/api.json"

for dir in "$work"/*/; do
    tenant=$(basename "$dir")
    npx --yes json-schema-to-typescript@15.0.4 -i "$dir/events.schema.json" -o "clients/typescript/$tenant.d.ts" --no-additionalProperties
    # The inbox API returns one notification shape for every event type; this ties
    # each event_type to its payload type, so a switch on event_type narrows it.
    events="${tenant^}Events" # the title cmd/openapi gives the tenant's events schema
    cat >> "clients/typescript/$tenant.d.ts" <<EOF

import type { components } from "./index";

/**
 * An in-app notification whose payload is typed by its event_type. Narrow it with
 * K, or pass it to a function generic over K to look up a per-event-type handler.
 */
export type Notification<K extends keyof $events = keyof $events> = {
  [E in K]: Omit<components["schemas"]["Notification"], "event_type" | "payload"> & {
    event_type: E;
    payload: $events[E];
  };
}[K];
EOF
    echo "export * as $tenant from \"./$tenant\";" >> clients/typescript/index.d.ts
done
