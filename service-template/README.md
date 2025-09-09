# Service Template

Baseline Go microservice template for CloudLab. This template establishes a consistent project layout, build/deploy scripts, and configuration loader to bootstrap new services quickly.

## Structure

```
service-template/
├── cmd/
│   └── server/
│       └── main.go
├── internal/
│   ├── config/
│   │   └── config.go
│   ├── domain/
│   ├── handlers/
│   ├── middleware/
│   ├── repositories/
│   └── services/
├── pkg/
├── api/
│   ├── proto/
│   ├── rest/
│   └── graphql/
├── deployments/
│   ├── docker/
│   │   ├── Dockerfile
│   │   └── .dockerignore
│   └── k8s/
│       └── README.md
├── scripts/
│   ├── build.sh
│   ├── dev.sh
│   ├── lint.sh
│   ├── run.sh
│   └── test.sh
├── test/
├── tools/
├── Makefile
├── .gitignore
└── go.mod
```

## Quick start

```
make build
make run
```

## Configuration

- Default values are embedded; override via YAML or environment variables.
- Env vars use prefix `SERVICE_` and replace dots with underscores.
- Optional `.env` file is supported for local development via `gotenv`.
- You can set `SERVICE_CONFIG_FILE` to point to a specific YAML file path.

Examples:

```bash
export SERVICE_SERVER_PORT=9090
export SERVICE_LOG_LEVEL=debug
./bin/service-template
```

YAML file lookup order:

- `./config.yaml`
- `./configs/config.yaml`
- `../configs/config.yaml`

Hot-reload:

- If a config file is used, non-critical values like `log.level` are reloaded on change.

## Notes

- Step 1 (Project Structure Setup) includes directory layout, Go module, build/deploy scripts, and a baseline configuration loader using environment variables with sensible defaults.


