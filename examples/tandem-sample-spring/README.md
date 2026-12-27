# tandem-sample-spring

A runnable Spring Boot example: the write-side tiers, the autoconfigured relay and the Admin API. With
Docker running, start it with `./examples/tandem-sample-spring/run.sh` (or `run.cmd` on Windows);
`run-lease.sh` runs it under `LEASE` coordination. The script prints what each step does.

See [Getting Started](../../guide/getting-started.md) for the same steps in your own application.

## The Admin API

The sample turns on the Admin API (`tandem.admin.enabled: true` in its `application.yml`) over the outbox it
has just written to, and deliberately leaves one row `FAILED` to replay or discard. When the narration ends the
application keeps running as a web server (Ctrl+C stops it) and prints the commands to try, with the real id of
that row:

```bash
curl http://localhost:8080/tandem/admin/v1/outbox/summary
curl http://localhost:8080/tandem/admin/v1/outbox/messages
curl http://localhost:8080/tandem/admin/v1/outbox/messages/1

# Replace 1 with the id the demo printed
curl -X POST http://localhost:8080/tandem/admin/v1/outbox/messages/1/replay
curl -X POST http://localhost:8080/tandem/admin/v1/outbox/messages/1/discard \
     -H 'Content-Type: application/json' \
     -d '{"acknowledgeOrderingBreak": true, "reason": "demo"}'

# Since 1.1 a discarded message can still be replayed, by naming it
curl -X POST http://localhost:8080/tandem/admin/v1/outbox/messages/1/replay

# Relay control, under the default SINGLE coordination
curl http://localhost:8080/tandem/admin/v1/relay/status
curl -X POST http://localhost:8080/tandem/admin/v1/relay/pause
curl -X POST http://localhost:8080/tandem/admin/v1/relay/resume
```

`GET /relay/buckets`, `GET /relay/buckets/{bucket}`, `GET /relay/workers` and
`POST /relay/buckets/{bucket}/release` need `LEASE` coordination: `SINGLE` refuses them with a `409` rather
than answer with misleading data. To try them on a bucket that has an owner:

```bash
./examples/tandem-sample-spring/run-lease.sh
```

## The command line

[`tandem-cli`](../../apps/tandem-cli/README.md) wraps the same endpoints in commands and flags. Build it from
source (it needs Go) and point it at the running sample:

```bash
make -C apps/tandem-cli build
./apps/tandem-cli/bin/tandem-cli --base-url http://localhost:8080/tandem/admin/v1 outbox summary --watch
./apps/tandem-cli/bin/tandem-cli --base-url http://localhost:8080/tandem/admin/v1 relay status
```

`--watch` redraws the summary in place: one bar each for `PENDING`, `IN_FLIGHT` and `FAILED`. Every command is
in the [command reference](../../apps/tandem-cli/docs/cli/tandem-cli.md).
