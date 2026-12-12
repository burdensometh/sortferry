# SortFerry

SortFerry builds immutable, pageable sorted exports from independently sealed worker batches. PostgreSQL stores receipts and visibility state. A separate HTTP object process stores the immutable bytes of leaves, intermediate runs and pages. Executors build either the layered legacy tree or the segmented tree. The control process keeps serving pages from the previously published generation while another route is being built.

## Run as a regular user

Use Go 1.24 and PostgreSQL 16. The isolated development environment supplies an empty database and a writable data directory. Run the object process yourself or use a supplied object service.

```sh
mkdir -p bin var
go build -mod=readonly -o bin/sortferry ./cmd/sortferry
export SORTFERRY_DSN='postgres://sortferry:sortferry_fixture@postgres:5432/sortferry?sslmode=disable'
export SORTFERRY_OBJECTS='http://127.0.0.1:8091'
export SORTFERRY_CURSOR_KEY='sortferry-isolated-example-key'
export SORTFERRY_SCRATCH="$PWD/var/scratch"
bin/sortferry objects --addr 127.0.0.1:8091 --root var/objects >var/objects.log 2>&1 &
bin/sortferry serve --addr 127.0.0.1:8090 --chunk 4 >var/control.log 2>&1 &
```

Adjust both addresses and the DSN to match a supplied isolated topology. The Compose example uses hosts `postgres`, `objects` and `control`. The application creates its own tables in the configured database. Keep the same signing key across control restarts to continue using issued tickets. Use a writable scratch path exclusive to the run. The object endpoint provides maintenance operations and is intended for an isolated storage network.

### Run the route-switch example with an assigned PostgreSQL database

From the repository root, with `SORTFERRY_DSN` set to the isolated database, run:

```sh
python3 -B ops/model_smoke.py
```

The example builds the application offline, starts an object service and controller on ephemeral loopback ports, then submits three synthetic worker batches. It constructs and publishes a legacy export, keeps its cursor open, and checks that the legacy generation remains current while the segmented build is ready. It then publishes the segmented generation, queries its new key range, continues the original cursor, and audits the new export. The JSON result includes generation and build IDs, actual query results, and a physical page digest. Use `--binary /path/to/sortferry` to reuse a compiled executable. Each invocation creates a new lane in the assigned database and removes its temporary object data when it exits. Use a run-specific database whose data can be discarded.

For offline compilation, provide Go 1.24.2, Python 3.10 or newer, and a readable Go module cache. Use a writable `GOCACHE` for compiled output. Prepare `GOMODCACHE` with `go mod download` against this repository's locked `go.mod` and `go.sum`. Preserve the cache's module files and `cache/download` metadata when transferring it to an isolated container.

| Module | Locked version |
| --- | --- |
| `github.com/jackc/pgx/v5` | `v5.7.2` |
| `github.com/jackc/pgpassfile` | `v1.0.0` |
| `github.com/jackc/pgservicefile` | `v0.0.0-20240606120523-5a60cdf6a761` |
| `github.com/jackc/puddle/v2` | `v2.2.2` |
| `golang.org/x/crypto` | `v0.31.0` |
| `golang.org/x/sync` | `v0.10.0` |
| `golang.org/x/text` | `v0.21.0` |

### Publish and read a generation

```sh
api=http://127.0.0.1:8090
curl -fsS "$api/ready"
curl -fsS -X POST "$api/v1/lanes" -d '{"name":"events","page_rows":2}'
curl -fsS -X POST "$api/v1/lanes/events/leaves" --data-binary @examples/run.json
curl -fsS -X POST "$api/v1/lanes/events/leaves" -d   '{"worker":"edge-b","request":"request-1","records":[{"key":"d","payload":"third","quantity":1}]}'
curl -fsS -X POST "$api/v1/lanes/events/builds"
# Use the returned build ID, shown here as 1 on an empty database.
bin/sortferry worker --build 1 --owner example-worker
curl -fsS -X POST "$api/v1/builds/1/publish"
curl -fsS -X POST "$api/v1/lanes/events/pages" -d '{"limit":1}'
curl -fsS "$api/v1/lanes/events/audit"
```

Set the desired route with `PUT /v1/lanes/events/route` and `{"route":"segmented"}`. Queue a new build, read its planned membership, then run a worker and publish the ready task. `GET /v1/builds/{id}` returns each stage receipt, with input count, read bytes, output summary and content digest. `GET /v1/lanes/{lane}` reports current and desired route, confirmed and visible counts, and confirmed leaf IDs outside the current generation. Worker daemon mode polls for assignments and does not publish them. Multiple workers can claim different tasks at once.

| Operation | Response |
| --- | --- |
| `POST /v1/lanes/{lane}/pages` | First page, ticket, expiry, and continuation for the selected generation. `low` is inclusive and `high` is exclusive. Omit the generation for the current head. |
| `GET /v1/lanes/{lane}/pages?cursor=…&limit=…` | Next records from the original generation. Use the token returned by the previous response. |
| `GET /v1/lanes/{lane}/pins` | Active tickets tied to physical generations. Renew with `PUT /v1/pins/{ticket}` and `{"ttl_seconds":60}`, and release with `DELETE`. |
| `GET /v1/lanes/{lane}/audit?generation=…` | Physical object, ordering, count, and source leaf checks. |
| `GET /v1/lanes/{lane}/reconcile?generation=…` | Read-back of original source objects and export totals. |
| `POST /v1/collect` | Inventory and age-based collection. Send `{"min_age_seconds":3600,"apply":false}` for a preview, then use `apply:true` to delete. |
| `GET /v1/activity` | In-flight submission phases from the controller handling the request. |
| `GET /v1/builds/{id}/objects?object=…` | The stages and output positions where an object was used. |
| `GET /v1/lanes/{lane}/forecast` and `GET /v1/builds/{id}/plan` | Estimate the next route's stage and page I/O from sealed receipts, or compare a queued build's estimate with actual stage receipts. |
| `GET /v1/lanes/{lane}/timeline` | Recent seal, build, and publication facts, with an optional event-kind filter and a continuation position. |
| `GET /v1/lanes/{lane}/compare?left=…&right=…` | Compare ordered positions in two generations, optionally within a key window. |
| `GET /v1/lanes/{lane}/member-order?build=…` | Compare the common members of the current exit and a candidate exit (`build` for a ready build, or `right` for a generation; `left` overrides the existing side). Reports the first equal-key order difference with the records and their source batches. |
| `GET /v1/lanes/{lane}/export?generation=…` | Stream verified records as NDJSON. A complete export ends with an end record and includes the row and byte totals. |

The ready build is a frozen snapshot, and page continuations are signed. Immutable bytes use the SFR version-one wire format. Each decoded record includes its origin leaf and its original position within that leaf. Within a lane, equal keys are always emitted in batch seal order — leaves are numbered as they seal — and records within one batch keep their original input order. Both routes follow this rule, so switching a lane between legacy and segmented does not reorder equal-key records, and a ticket pinned to the previous generation keeps reading that generation in its original order to completion. Before publishing a candidate build, use the member-order comparison to confirm that the common members of the existing and candidate exits keep the same equal-key order; when they differ, it reports the first differing key and position, the two records involved, and the worker batches they came from. A seal request is keyed by lane, worker, and request. Repeating the same records returns the original receipt, and submitting different records under that key returns a conflict. The response includes temporary spill bytes and durable output bytes.

## Inspect an interrupted build

```sh
bin/sortferry worker --build 2 --owner stopped --stop-after-stage 1
curl -fsS "$api/v1/builds/2"
bin/sortferry inspect --id "$object_id" --limit 3
curl -fsS -X POST "$api/v1/builds/2/requeue" -d '{"owner":"stopped"}'
bin/sortferry worker --build 2 --owner next
```

The stop option exits with status 75 after the named stage count has been written to control storage. Only requeue after ensuring the previous executor is offline. A replayed build retains the leaf and route snapshot originally assigned to it. `ingress_delay_ms` on a seal request can reproduce an interrupted or held upload in an isolated development lane.

`sortferry catalog` offers `snapshot`, `diff`, `groups` and `transcript` actions. The group action reads source quantities from a published generation. The transcript writes a header, verified records and a footer as NDJSON. `inspect` checks a physical object and optionally displays a bounded sample. `transfer` copies an object out or in with digest verification. `pack` creates a stored run from sorted NDJSON. `adopt` checks an ordered list of stored page objects produced by an offline executor, claims a queued build, and makes it ready for a separate publication step.

Use `archive --action save --lane events --file events.tar` to save a generation manifest and the exact physical bytes for its pages and leaves. Use `archive --action verify --file events.tar` to verify that archive offline. `archive --action load-objects` restores validated object bytes from an existing archive into a configured object process. The destination control database and lane history remain independent.

## Verify the isolated topology

The host can run `sh ops/verify.sh` after preparing the Compose images. It builds and tests the Go code, starts PostgreSQL and the object and control services, and runs `ops/scenario.py` as UID 1000 in the client image. That client submits real worker data, executes native workers, reads old and new generations and checks persistence after a service restart. The verifier also runs `ops/model_smoke.py` as UID 1000 with a separate database on the same PostgreSQL instance. The script uses a disposable Compose project and clears its own volumes when it exits. A host coordinating several validations should set a unique `COMPOSE_PROJECT_NAME` per attempt.
