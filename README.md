# shardpilot

Šardovano key-value skladište u memoriji. Nekoliko čvorova, koordinator koji zna gde je koji šard, migracija, generator opterećenja i merenje p99. Go i Docker Compose.

## Ko radi

- Viktor Srbljin, R2 2/2026 — rebalansiranje na vrućim tačkama: reaktivna i prediktivna politika, na stalnoj, periodičnoj i iznenadnoj vrućoj tački.
- Uroš Đošić, R2 23/2026 — pad čvora: primary-backup, detekcija otkaza, prelazak na rezervu i nova kopija. Sinhrona i asinhrona replikacija, i kako timeout detekcije utiče na oporavak.

## Struktura

- `cmd/coordinator`, `internal/coordinator` — mapa šardova, kontrolna petlja, migracija, detekcija otkaza
- `cmd/node`, `internal/node` — čvor: skladište, ograničen kapacitet, brojači, izvoz i uvoz šarda
- `internal/shardmap`, `internal/api` — ključ → šard → čvor, HTTP tipovi
- `internal/policy` — static, reactive, predictive
- `internal/client` — rutiranje na klijentu, osvežavanje mape na 421
- `cmd/loadgen`, `internal/loadgen` — generator i scenariji
- `forecaster/` — prognoza opterećenja
- `analysis/` — grafici iz CSV-a
- `deploy/` — Dockerfile i Docker Compose
- `docs/` — beleške

## Pokretanje

```sh
docker compose -f deploy/docker-compose.yml up --build
POLICY=reactive docker compose -f deploy/docker-compose.yml up --build
docker compose -f deploy/docker-compose.yml run --rm loadgen -scenario=hot-static -rate=2000 -duration=3m
docker compose -f deploy/docker-compose.yml kill node2
```

## Heartbeats

Nodes report to the coordinator every 500 ms. The coordinator marks a node
dead after 2 s without a heartbeat and logs the detection time; a later
heartbeat marks it alive again. `GET /nodes/health` on the coordinator returns
`starting`, `alive`, or `dead` for each configured node, along with the last
heartbeat and detection times. These are liveness observations; promotion and
data recovery are separate steps.

For experiments, set `HEARTBEAT_INTERVAL` and `HEARTBEAT_TIMEOUT` in Compose
(for example, `HEARTBEAT_TIMEOUT=1s`). The coordinator uses its own receipt time
for detection, so clock differences between containers do not affect the
timeout.

## Backup bootstrap

With `REPLICAS=1`, the coordinator seeds one backup per shard using the
existing freeze, export, and import routes. A backup is listed in `/shardmap`
only after its initial snapshot has been imported. The backup holds the data
but does not serve client requests while the primary is active. Missing seeds
are retried on later control-loop ticks.

Continuous write replication and failover are separate steps. This bootstrap
stage alone does not keep a backup current after new writes.

## Write replication

With a seeded backup, the primary sends each subsequent write to that backup.
`SYNC_REPLICATION=true` acknowledges a write after the backup accepts it;
`SYNC_REPLICATION=false` acknowledges after placing it in a bounded in-memory
queue. The queue sends writes in shard order and retries while the primary is
active. A crash can lose acknowledged asynchronous writes still in that queue.

Set `REPLICATION_DELAY` in Compose to slow the backup deliberately (for
example, `REPLICATION_DELAY=100ms`) and make the difference between the two
modes visible. The default is no extra delay. These copies remain in RAM.

## Node failover

When a heartbeat timeout marks a node dead, the coordinator promotes a seeded
live backup for each affected shard, increments its epoch, removes the dead
node from replica assignments, and seeds replacement backups on surviving
nodes. Clients refresh their shard map after connection errors and retry.
`GET /nodes/health` reports liveness; `/shardmap` shows promotion and the
restored replica assignments. A returning node receives the current map.

If a shard has no seeded live backup, there is no copy to promote and that
shard remains unavailable. This prototype measures a single abrupt node
failure, with the coordinator and other nodes still running.

## Recovery experiment

Run one fresh, isolated Compose stack per configuration from the repository
root. The script uses the static policy, one backup per shard, and abruptly
kills `node2` after three seconds of writes to one of its shards:

```sh
scripts/run_recovery.sh sync 1s
scripts/run_recovery.sh async 1s
scripts/run_recovery.sh sync 2s
scripts/run_recovery.sh async 2s
python -m pip install -r analysis/requirements.txt
python analysis/plot_recovery.py results/recovery-*/summary.json
```

Each run writes `summary.json` and `writes.csv` under its own ignored `results/`
directory. `summary.json` gives the time from the Docker crash timestamp to
failure detection, the first successful read from the promoted backup, and
publication of a replacement backup. It also counts writes acknowledged before
the crash that are retained, lost, or unverified after failover. An unverified
read is not counted as data loss. `writes.csv` lets you inspect each audited
key. The plot compares recovery times and the share of acknowledged writes
lost across runs. [Sample results](docs/recovery-experiment.md) show one run
per mode and timeout setting.

The default artificial backup delay is 40 ms; set `REPLICATION_DELAY` to change
the async loss window. `WRITE_RATE` (default 80 writes/s),
`PRECRASH_SECONDS` (default 3), and `COORDINATOR_PORT` can also be set for the
script. Keep these settings equal when comparing replication modes. Use
repeated runs for conclusions: the detector
polls periodically and the number of writes in flight at the crash varies.
The measurement starts only after a seeded backup has the sentinel value.
`crash.txt` uses Docker's container finish timestamp, and only earlier write
acknowledgements enter the loss count. This experiment covers one node crash
with a live seeded backup; it does not model a coordinator crash.
