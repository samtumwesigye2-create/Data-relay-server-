# Railway deployment checklist

Deploy this repository as its own Railway service. Do not place it inside UGAMAP.

## Required variables

- `DRS_API_KEY` — long random administrator key.
- `DRS_SERVICE_KEYS` — JSON object containing independent keys for `ugamap`, `ugaship`, and `warehouse`.
- `DRS_RETENTION_DAYS=90`

Example shape only (never commit real values):

`{"ugamap":"<random-key>","ugaship":"<random-key>","warehouse":"<random-key>"}`

## Generic NEXUS destination dispatch

The generic worker dispatches only to destinations explicitly configured in both maps:

- `PULSAR_TARGET_URLS_JSON` — allow-listed destination base URLs keyed by canonical system ID.
- `PULSAR_TARGET_TOKENS_JSON` — destination-specific JANUS bearer tokens keyed by the same system ID.

Example shapes only (never commit real values):

```json
PULSAR_TARGET_URLS_JSON={"UNG-HORUS":"https://horus.example"}
PULSAR_TARGET_TOKENS_JSON={"UNG-HORUS":"<short-lived-JANUS-service-token>"}
```

The worker posts to `/v1/nexus/inbound`, preserves event metadata, and uses durable queue leases to avoid concurrent dispatch by multiple worker instances. Do not configure arbitrary or user-supplied URLs. Configure tokens through the deployment secret manager and rotate them. `MACHINE_MIND_BASE_URL` remains a legacy URL fallback, but `MACHINE_MIND_NEXUS_TOKEN` is required for authenticated delivery.

Only configured targets can be dispatched. Unconfigured destinations are moved to the DLQ with a stable reason; configure and explicitly redrive after correcting the target mapping.

## Persistent storage

The current server defaults to SQLite (`data_relay.db`). Attach a Railway persistent volume and set:

`DRS_DB=/data/data_relay.db`

Mount the volume at `/data` so audit/event history survives redeploys.

## Deployment

Railway reads `railway.json` and starts:

`uvicorn server_entrypoint:app --host 0.0.0.0 --port $PORT`

Health check: `/health`
Dashboard: `/dashboard-ui`

## Acceptance checks

1. `/health` returns healthy.
2. `/dashboard-ui` loads the Data Relay console.
3. `/service-registry` with the admin API key shows UGAMAP, UGASHIP, and Warehouse.
4. `/integrity/verify` reports `ok: true`.
5. Send one UGAMAP event using `X-Service-ID: ugamap` and its service key.
6. Confirm UGAMAP changes from `never_seen` to an active/recent state in `/service-status`.

Do not connect production collectors until these checks pass.
