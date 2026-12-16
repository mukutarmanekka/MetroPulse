from pathlib import Path
import re
import sys


ROOT = Path(__file__).resolve().parents[1]
ENV_EXAMPLE = ROOT / ".env.example"
COMPOSE = ROOT / "infra" / "docker-compose.yml"
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"


def main() -> int:
    required = {
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_PORT",
        "MINIO_ROOT_USER",
        "MINIO_ROOT_PASSWORD",
        "SILVER_RUN_ID",
        "TLC_REPORTING_PERIOD",
        "TLC_SOURCE_KEY",
        "WEATHER_SOURCE_KEY",
        "BRONZE_BUCKET",
        "SILVER_BUCKET",
        "S3_ENDPOINT",
        "S3_ACCESS_KEY",
        "S3_SECRET_KEY",
    }
    required_files = (
        ENV_EXAMPLE, COMPOSE, WORKFLOW,
        ROOT / "sql" / "15_reliability_control.sql",
        ROOT / "src" / "operations" / "batch.py",
        ROOT / "src" / "validation" / "schema_contracts.py",
        ROOT / "tests" / "test_schema_contracts.py",
        ROOT / "tests" / "integration" / "test_storage_integrations.py",
        ROOT / "scripts" / "benchmark_pipeline.py",
        ROOT / "scripts" / "run_benchmark.ps1",
        ROOT / "scripts" / "test_idempotency.ps1",
        ROOT / "scripts" / "test_recovery.ps1",
        ROOT / "docs" / "reliability_runbook.md",
    )
    for path in required_files:
        if not path.is_file():
            raise SystemExit(f"Missing required configuration file: {path.relative_to(ROOT)}")

    env_text = ENV_EXAMPLE.read_text(encoding="utf-8")
    present = {
        match.group(1)
        for line in env_text.splitlines()
        if (match := re.match(r"^\s*([A-Z][A-Z0-9_]*)\s*=", line))
    }
    missing = sorted(required - present)
    if missing:
        raise SystemExit(f".env.example is missing required keys: {', '.join(missing)}")

    workflow_text = WORKFLOW.read_text(encoding="utf-8")
    if "tests/integration" not in workflow_text or not any(image in workflow_text for image in ("pgsty/silo:", "minio/minio:")):
        raise SystemExit("CI workflow must run the Spark storage integration suite against MinIO")
    if "postgres:" not in workflow_text or "METROPULSE_INTEGRATION" not in workflow_text:
        raise SystemExit("CI workflow must provision PostgreSQL for Spark JDBC integration tests")

    compose_text = COMPOSE.read_text(encoding="utf-8")
    if "services:" not in compose_text or "postgres" not in compose_text:
        raise SystemExit("Compose file does not define the expected services")
    if "silo" not in compose_text.lower() and "minio" not in compose_text.lower():
        raise SystemExit("Compose file does not define the S3-compatible object store")

    print("CONFIG_VALIDATION=SUCCESS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
