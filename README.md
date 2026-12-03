# Opsway Monitoring

Standalone Go backend service for **Opsway Monitoring** (`monitoring.opsway.eu`), providing uptime and synthetic probes, incident management, heartbeats, status pages, maintenance windows, and scheduled SLA/uptime reports.

## Architecture

Opsway Monitoring integrates with the **Opsway Hub Control Plane** (`api.opsway.eu`) using the standardized 6-Pillar Contract (`pkg/hubsdk`):

- **Auth & Entitlements**: Verifies Hub-issued RS256 Team Session JWTs (`/.well-known/jwks.json`) and scoped Team API keys (`opsway_...` via `/v1/internal/validate-api-key`, cached 60s), enforcing the `monitoring` product entitlement.
- **Quotas & Retention**: Enforces plan ceilings and retention limits via Hub `/v1/internal/quota-state`.
- **Usage Metering & Catalog**: Exposes internal Hub pull endpoints (`GET /v1/internal/usage` and `GET /v1/internal/catalog-resources`).
- **Lifecycle Events**: Consumes Redis Streams (`hub.lifecycle`, consumer group `monitoring`) to purge tenant data from PostgreSQL and ClickHouse on `hub.team.deleted`.
- **Native MCP Server**: Exposes JSON-RPC 2.0 MCP tools on `POST /mcp` (`monitoring.list_monitors`, `monitoring.get_incidents`, `monitoring.get_checks`) federated behind Opsway Hub `/v1/mcp`.

### CLI Subcommands (`cmd/`)

| Command | Description |
| --- | --- |
| `monitoring api` | Starts the standalone Echo v4 REST & MCP API server (`internal/hubapi/`). |
| `monitoring report` | Runs the Monitoring report generator worker (`cmd/report.go`). |

### Repository Layout

```text
.
├── cmd/                   # Cobra CLI entrypoints (root.go, report.go)
├── internal/
│   ├── connectors/        # PostgreSQL, ClickHouse, and Redis clients
│   ├── entities/          # GORM models (Monitor, Incident, Heartbeat, StatusPage, Maintenance, Report, etc.)
│   ├── hubapi/            # Standalone Echo REST & MCP server and handlers
│   ├── probes/            # Probe runners (http, tcp, udp, dns, icmp, websocket, browser, mysql, postgres, redis)
│   └── ...                # Domain services (alerting, check, escalation, forecaster, heartbeats, incident,
│                          #   maintenance, monitor, notification, prober, report, statuspage, etc.)
├── pkg/hubsdk/            # Reusable Opsway Hub Control-Plane SDK (JWKS, middleware, lifecycle consumer)
└── migrations/            # Database migration scripts (001_migrate_from_monolith.sql)
```

## API Endpoints

- **Health**: `GET /health`
- **Internal Hub Contracts** (`Bearer <OPSWAY_HUB_INTERNAL_KEY>`):
  - `GET /v1/internal/usage?tenant=team_<id>`
  - `GET /v1/internal/catalog-resources?tenant=team_<id>`
- **Product REST API** (`/v1/teams/:teamId/*`):
  - `GET/PUT /settings` (`PUT` requires `ADMIN`)
  - `GET/POST /monitors`, `GET/PUT/DELETE /monitors/:monitorId`
  - `GET /incidents`, `GET /incidents/analytics`, `GET /incidents/:incidentId`, `PATCH /incidents/:incidentId/acknowledge`, `PATCH /incidents/:incidentId/resolved`
  - `GET/POST /reports`, `GET/DELETE /reports/:reportId`
  - `GET /status-pages`, `GET /maintenance`, `GET /heartbeats`
- **MCP**: `POST /mcp`

## Configuration (Environment Variables)

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `8080` | HTTP server listen port |
| `POSTGRES_DSN` | `opsway_monitoring` DB | Isolated PostgreSQL connection string |
| `CLICKHOUSE_DSN` | — | ClickHouse DSN (optional for `api`, required for `report`) |
| `REDIS_HOST` | `redis-ha-s-hl.redis` | Redis / Sentinel host |
| `REDIS_PORT` | `26379` | Redis / Sentinel port |
| `REDIS_SENTINEL_MODE` | — | Enable Redis Sentinel mode |
| `REDIS_MASTER_NAME` | `mymaster` | Redis Sentinel master name |
| `OPSWAY_HUB_URL` | `http://api.backend.svc.cluster.local:80` | Opsway Hub base URL |
| `OPSWAY_HUB_INTERNAL_KEY` | — | Shared secret for internal Hub endpoints |

## Local Development & Testing

Requires **Go 1.26+** (or Go 1.24+ with `GOTOOLCHAIN=auto`).

```bash
# Build
go build -o service main.go

# Run API server
./service api

# Run report worker
./service report

# Run tests
go test -v ./...
```

### Docker

The Docker image installs Chromium on Alpine 3.21 to support `chromedp` browser probes:

```bash
docker build -t opsway-monitoring .
docker run -p 8080:8080 opsway-monitoring api
```

## CI/CD & Deployment

- **Release CI** (`.github/workflows/release.yaml`): Builds and pushes `naueramant/opsway-monitoring` on pushes to `main`.
- **Deployment**: Managed via Flux CD in [`opsway-io/cluster`](https://github.com/opsway-io/cluster) (`apps/monitoring/`).
