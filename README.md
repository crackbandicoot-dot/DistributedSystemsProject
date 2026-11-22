# Distributed Systems Project

A Distributed System project on Python using Ray as framework.

## Setup

Run from the **root of the repo**:

```bash
bash scripts/setup.sh
source .venv/bin/activate
```

## Tests

Local tests (no Docker needed):

```bash
pytest -m "not cluster"
```

Cluster smoke tests (Ray cluster in Docker):

```bash
docker compose up --build -d --scale worker=3
docker compose exec -e RAY_ADDRESS=auto head python -m pytest -m cluster -v
docker compose down
```

Ray dashboard: http://localhost:8265

## Documentation

- [Domain models and contracts](docs/domain-contracts.md)