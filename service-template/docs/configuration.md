# Configuration Guide

This service template provides a robust configuration system with:

- Environment-based overrides (prefix `SERVICE_`)
- Optional `.env` file support for local development
- YAML config file with hot-reload for non-critical settings
- Defaults, normalization, and validation
- Environment placeholder expansion in YAML (e.g., `${SERVICE_LOG_LEVEL:-info}`)

## Sources and Precedence

1. Environment variables (highest precedence)
2. YAML file (`SERVICE_CONFIG_FILE` or discovered paths)
3. Defaults embedded in code
4. Optional `.env` file (loaded for local dev)

## Environment Variables

- Prefix: `SERVICE_`
- Dots in keys become underscores, e.g. `server.port` → `SERVICE_SERVER_PORT`

Examples:

```bash
export SERVICE_SERVER_PORT=9090
export SERVICE_LOG_LEVEL=debug
```

## YAML Configuration

Lookup order:

- `./config.yaml`
- `./configs/config.yaml`
- `../configs/config.yaml`

Or specify explicitly:

```bash
export SERVICE_CONFIG_FILE=./configs/config.yaml
```

Example (`configs/config.example.yaml`):

```yaml
server:
  port: 8080
  debug: true

log:
  level: ${SERVICE_LOG_LEVEL:-info}
```

Environment placeholders use `${VAR}` or `${VAR:-default}` and are expanded at runtime.

## Hot Reload

- If a config file is used, changes to it are watched and reloaded at runtime.
- Non-critical settings like `log.level` are applied live (log level is updated on change).
- Critical settings (e.g., `server.port`) are read at startup; changing them requires a restart.

## Validation

- `server.port`: must be in [1, 65535]
- `log.level`: one of `debug`, `info`, `warn`, `error`

Invalid configuration causes startup errors; invalid hot-reload changes are ignored.

## Local Development

Use an env file to avoid exporting variables globally:

```bash
cp configs/env.example .env
# edit .env, then run
make run
```

`gotenv` loads `.env` automatically if present at project root.

## Notes

- Prefer environment variables for secrets. YAML supports `${ENV}` placeholders for secret injection via env.
- In Kubernetes, mount ConfigMap/Secret as env vars or files; point `SERVICE_CONFIG_FILE` to file if needed.
