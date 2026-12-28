# status-service

The status-service provides status and persistence utilities used by other components in this monorepo.

## Getting Started

1. Build
   ```bash
   go build ./...
   ```
2. Run
   ```bash
   go run ./status-service
   ```

## Configuration

- See `main.go` for entrypoint and flags. Environment variables are prefixed with `QUBIC_STATUS_SERVICE_`.

## Status source

`SYNC_STATUS_SOURCE` defines where the status of the current epoch comes from. The api is the same for both sources and
both use the same store, so it is possible to switch in both directions.

### `archiver` (default)

The status comes from the archiver (`ARCHIVER_HOST`). A tick counts as processed, if the data of archiver and
elasticsearch match. The service only makes progress while the archiver is running and up to date.

### `redis`

Runs without archiver:

| Information                | Source                                                                                            |
|----------------------------|---------------------------------------------------------------------------------------------------|
| current epoch, latest tick | redis hash `REDIS_KEY_NAME`, written by the `tick-data-consumer` (needs `REDIS_ENABLED=true` there) |
| first tick of the epoch    | first computor list of the epoch in elasticsearch (`ELASTIC_COMPUTORS_INDEX`)                      |
| previous epochs            | tick intervals in elasticsearch                                                                   |

A tick counts as processed, if its tick data and all transactions that are listed in the tick data are searchable in
elasticsearch. Redis needs to belong to the elasticsearch cluster that is used by the service.

- **Empty ticks** are not stored in elasticsearch. A tick without tick data counts as empty, if tick data was ingested at
  least `SYNC_EMPTY_TICK_DELAY` ago for a tick that is `SYNC_EMPTY_TICK_DISTANCE` or more ticks ahead. The distance must
  not be smaller than the number of workers of any tick data publisher (they publish that many ticks in random order) and
  the delay needs to be clearly larger than the refresh interval of the index. This relies on publishers not leaving out
  ticks. If a publisher or archiver is set to a later start tick while the others are behind, then the ticks in between
  can be reported as empty until their data arrives.
- **Epoch change**: the new epoch starts as soon as the final tick intervals of the previous epoch are stored. After 5
  minutes the service continues with the last known interval of the previous epoch and replaces it later.
- **Outdated redis data** (for example after a failover) is ignored until it catches up with the last processed tick.
- **Several tick intervals per epoch**: if the network skips ticks within the current epoch, then the skipped ticks are
  reported as empty until the epoch is over and its final tick intervals are stored.
- **First start**: without stored tick the service starts up to 1000 ticks before the latest tick. Use `SYNC_START_TICK` to start earlier.

### Archiver check

With source `redis` set `SYNC_ARCHIVER_CHECK=true` on machines with an archiver to compare the archiver data to
elasticsearch. The check has its own progress and does not influence the status. Mismatches are only logged and counted. Metrics:
`archiver_check_archiver_tick`, `archiver_check_last_checked_tick` and `archiver_check_errors_gauge`.
