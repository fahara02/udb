# Calls smoke

A whole call with nothing pretended: a UDB broker built with the `webrtc` feature,
a LiveKit server, the TypeScript SDK's calls handler, the client that
`udb gen calls` writes, and Chromium sending picture and sound.

```sh
docker compose -f docker-compose.integration.yml --profile sfu up -d --wait udb-livekit livekit coturn
# create the operator: see .github/workflows/sfu-smoke.yml
(cd sdk/typescript && npm ci && npm run build)
cd scripts/calls-smoke && npm ci && npx playwright install --with-deps chromium && node smoke.mjs
```

Settings, with the compose file's values as defaults: `UDB_CALLS_DATA`,
`UDB_CALLS_NATIVE`, `UDB_CALLS_TENANT`, `UDB_CALLS_PROJECT`, `UDB_CALLS_USERNAME`,
`UDB_CALLS_PASSWORD`. With `UDB_CALLS_RESTART_BROKER` and
`UDB_CALLS_RESTART_LIVEKIT` (shell commands that return when the server is up
again) the call has to survive those restarts too. With `UDB_CALLS_RECORD=1` it is
recorded as well: start the compose file's `sfu-record` profile and create the bucket
`calls` first. A first picture and a return after a lost network may take
`UDB_CALLS_LIMIT_SECONDS` (10). `UDB_CALLS_PAUSE_LIVEKIT` and
`UDB_CALLS_UNPAUSE_LIVEKIT` are the commands that cut the network off and restore it.
