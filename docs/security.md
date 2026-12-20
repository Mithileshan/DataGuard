# DataGuard security considerations

## Trust boundary

DataGuard is a local demonstration platform. Docker Compose publishes PostgreSQL (127.0.0.1:15434), API
(127.0.0.1:18000), Prometheus (127.0.0.1:19090), Grafana (127.0.0.1:13000), dashboard (127.0.0.1:18503) and
Airflow (127.0.0.1:18081) on loopback only. Demonstration credentials are stored in Compose and `.env.example`
(local values only). Airflow basic-auth API is enabled for local orchestration; Grafana anonymous viewer is
enabled for screenshot capture. The API has no authentication/authorization and must stay on a private network.
All datasets are synthetic.

## Controls implemented

- No real credentials, API keys or cloud accounts are committed; `.env` is gitignored.
- All SQL identifiers (table, column, reference table/column) are validated with `^[a-z_][a-z0-9_]{0,62}$`;
  values use psycopg2 parameters. Custom checks come from a fixed server-side registry and are formatted only with
  a validated table identifier.
- Rule configuration is validated at creation time (required config keys, regex compilation, severity, allowed
  rule types, columns must exist in the dataset table).
- Prometheus labels use bounded dataset/rule-type/status/severity/column values from registered objects.
- Notifications are stored locally (`simulated=true`); no unsolicited external messages are sent.
- Pinned dependencies and container tags: `postgres:17-alpine`, `prom/prometheus:v3.1.0`,
  `grafana/grafana:11.4.0`, `apache/airflow:2.10.5-python3.11`, FastAPI 0.115.6, Great Expectations 1.9.3,
  SQLAlchemy 2.0.36, psycopg2-binary 2.9.10, Streamlit 1.41.1, pandas 2.2.3, requests 2.32.3.
- Error responses avoid exposing secrets; database passwords are not logged by application code.

## Not implemented / limitations

- API authentication and authorization (tokens, roles) are not implemented; add before shared use.
- Dependency vulnerability scanning (`pip-audit`) and container-image scanning (`trivy`) are not configured for
  DataGuard. Add both and document findings before non-demo use.
- Airflow and Grafana demonstration passwords are simple and shared in Compose; replace them for any shared
  environment. Grafana anonymous access should be disabled outside the local demo.
- TLS is not configured; terminate TLS at a reverse proxy for any non-loopback deployment.
- Replay relies on transaction order and quarantine status checks, not a distributed lock; concurrent replay of
  the same quarantine record is not explicitly locked in application code (the partial unique index protects
  active quarantine duplicates).
