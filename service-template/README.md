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

## Prerequisites

- Go 1.25+
- Protocol Buffer compiler (`protoc`)

### Installing protoc

**Ubuntu/Debian:**
```bash
sudo apt update
sudo apt install -y protobuf-compiler
```

**macOS:**
```bash
brew install protobuf
```

**Windows:**
Download from [Protocol Buffers releases](https://github.com/protocolbuffers/protobuf/releases) or use:
```bash
choco install protoc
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

## gRPC Integration

- Enable and configure in YAML or env:

```yaml
grpc:
  enabled: true
  port: 9090
  reflection: true
```

Env equivalents:

```bash
export SERVICE_GRPC_ENABLED=true
export SERVICE_GRPC_PORT=9090
```

- Code generation for `.proto` files under `api/proto`:

```bash
make proto-tools   # one-time plugin install (requires protoc)
make proto-gen     # generates to internal/genproto
```

**Note:** `make proto-tools` installs Go plugins but requires `protoc` to be installed first (see Prerequisites above).

Register your services via the gRPC registrar hook in `cmd/server/main.go` (currently a no-op) when you add generated code.
