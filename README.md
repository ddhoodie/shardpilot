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
