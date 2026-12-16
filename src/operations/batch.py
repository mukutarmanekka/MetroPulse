"""Incremental, idempotent MetroPulse batch orchestration."""
import argparse
import json
import logging
import os
import re
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import boto3
import psycopg
from botocore.config import Config
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")
LOG = logging.getLogger("metropulse.pipeline")


class JsonFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
        }
        payload.update(getattr(record, "event_fields", {"message": record.getMessage()}))
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging():
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    LOG.handlers.clear()
    LOG.addHandler(handler)
    LOG.setLevel(logging.INFO)


def db():
    return psycopg.connect(host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        dbname=os.getenv("POSTGRES_DB", "metropulse"),
        user=os.getenv("POSTGRES_USER", "metropulse"),
        password=os.getenv("POSTGRES_PASSWORD", ""))


def periods_between(start, end):
    if end < start:
        raise ValueError("end date must not be earlier than start date")
    result, current = [], date(start.year, start.month, 1)
    while current <= date(end.year, end.month, 1):
        result.append(current.strftime("%Y-%m"))
        current = date(current.year + (current.month == 12),
                       1 if current.month == 12 else current.month + 1, 1)
    return result


def source_key_for(period, count):
    template = os.getenv("TLC_SOURCE_KEY_TEMPLATE")
    if template:
        return template.format(period=period)
    key = os.getenv("TLC_SOURCE_KEY")
    if key and period == os.getenv("TLC_REPORTING_PERIOD", "2024-01"):
        return key
    return f"raw/tlc/yellow/{period}/yellow_tripdata_{period}.parquet"


def s3():
    return boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "metropulse"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", ""),
        region_name=os.getenv("S3_REGION", "us-east-1"),
        config=Config(s3={"addressing_style": "path"}))


def head_object(bucket, key):
    obj = s3().head_object(Bucket=bucket, Key=key)
    return {"etag": obj["ETag"].strip('"'), "size": int(obj["ContentLength"]),
            "last_modified": obj.get("LastModified")}


def source_version_changed(existing, head, force=False):
    if force or not existing:
        return True
    return (existing[0] != head["etag"] or existing[1] != head["size"]
            or existing[2] != "SUCCEEDED")


def maybe_test_failpoint(stage_name):
    if (os.getenv("METROPULSE_ENABLE_TEST_FAILPOINTS") == "1"
            and os.getenv("METROPULSE_TEST_FAIL_AFTER_STAGE") == stage_name):
        raise RuntimeError(f"Intentional test failpoint after stage: {stage_name}")


def reconciliation_matches(source_rows, deduplicated_rows, silver_rows,
                           quarantined_rows, warehouse_rows,
                           weather_silver_rows=None, weather_warehouse_rows=None):
    trips_match = (
        deduplicated_rows == silver_rows + quarantined_rows
        and silver_rows == warehouse_rows
    )
    weather_match = (
        weather_silver_rows is None
        or weather_silver_rows == weather_warehouse_rows
    )
    return source_rows >= deduplicated_rows and trips_match and weather_match


def source_changed(bucket, key, head, force):
    if force:
        return True
    with db() as conn:
        row = conn.execute("""SELECT etag, object_size, status FROM control.source_manifest
            WHERE bucket_name=%s AND object_key=%s""", (bucket, key)).fetchone()
    return source_version_changed(row, head, force)


def log_event(**fields):
    LOG.info("pipeline_event", extra={"event_fields": fields})


def run_command(command, stage_name, env=None, stdin=None):
    log_event(event="stage_started", stage=stage_name)
    result = subprocess.run(command, cwd=ROOT, env=env, input=stdin, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    for line in result.stdout.splitlines():
        log_event(stage=stage_name, output=line)
    if result.returncode:
        raise RuntimeError(f"{stage_name} failed with exit code {result.returncode}")
    return result.stdout


def sql_file(path, variables=None):
    command = ["docker", "exec", "-i", os.getenv("POSTGRES_CONTAINER", "metropulse-postgres"),
        "psql", "-X", "-v", "ON_ERROR_STOP=1"]
    for name, value in (variables or {}).items():
        command.extend(["-v", f"{name}={value}"])
    command.extend(["-U", os.getenv("POSTGRES_USER", "metropulse"),
                    "-d", os.getenv("POSTGRES_DB", "metropulse")])
    return run_command(command, f"sql:{path}",
        stdin=(ROOT / path).read_text(encoding="utf-8-sig"))


def sql_scope(source_key, period, mode, start, end):
    return {
        "source_key": source_key,
        "reporting_period": period,
        "start_date": start.isoformat() if mode == "backfill" else "",
        "end_date": end.isoformat() if mode == "backfill" else "",
    }


def spark(module, env):
    output = run_command(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
        str(ROOT / "scripts" / "run_spark.ps1"), module], module, env=env)
    metrics = {}
    for line in output.splitlines():
        match = re.match(r"^([A-Z][A-Z0-9_]*)=(.*)$", line.strip())
        if match:
            key, value = match.groups()
            try:
                metrics[key.lower()] = int(value)
            except ValueError:
                metrics[key.lower()] = value
    return metrics


def create_run(period, mode, start, end, meta):
    with db() as conn:
        return conn.execute("""INSERT INTO control.pipeline_runs
            (pipeline_name, reporting_period, status, run_mode, requested_start_date,
             requested_end_date, metadata)
            VALUES ('MetroPulse batch',%s,'STARTED',%s,%s,%s,%s::jsonb) RETURNING run_id""",
            (period, mode, start, end, json.dumps(meta))).fetchone()[0]


def stage(run_id, name, action, input_rows=None):
    started = time.perf_counter()
    with db() as conn:
        conn.execute("""INSERT INTO control.pipeline_stages
            (run_id,stage_name,status,input_row_count) VALUES (%s,%s,'STARTED',%s)
            ON CONFLICT (run_id,stage_name) DO UPDATE SET status='STARTED',
            started_at=CURRENT_TIMESTAMP,finished_at=NULL,duration_ms=NULL,error_message=NULL""",
            (run_id, name, input_rows))
    log_event(run_id=run_id, stage=name, status="STARTED")
    try:
        result = action()
        elapsed = int((time.perf_counter()-started)*1000)
        meta = result if isinstance(result, dict) else {}
        input_count = meta.get("source_rows")
        output_rows = meta.get("silver_rows", meta.get("weather_hourly_rows"))
        if output_rows is None:
            output_rows = next((v for k,v in meta.items()
                                if k.endswith("_rows") and isinstance(v,int)), None)
        with db() as conn:
            conn.execute("""UPDATE control.pipeline_stages SET status='SUCCEEDED',
                finished_at=CURRENT_TIMESTAMP,duration_ms=%s,
                input_row_count=COALESCE(%s,input_row_count),
                output_row_count=%s,metadata=%s::jsonb
                WHERE run_id=%s AND stage_name=%s""",
                (elapsed, input_count, output_rows, json.dumps(meta, default=str), run_id, name))
        log_event(run_id=run_id, stage=name, status="SUCCEEDED", duration_ms=elapsed)
        return result
    except Exception as exc:
        elapsed = int((time.perf_counter()-started)*1000)
        with db() as conn:
            conn.execute("""UPDATE control.pipeline_stages SET status='FAILED',
                finished_at=CURRENT_TIMESTAMP,duration_ms=%s,error_message=%s
                WHERE run_id=%s AND stage_name=%s""",
                (elapsed, str(exc)[:8000], run_id, name))
        log_event(run_id=run_id, stage=name, status="FAILED", error=str(exc))
        raise


def save_manifests(entries, run_id):
    with db() as conn:
        for bucket,key,head,silver_id,metrics,schema_hash in entries:
            conn.execute("""INSERT INTO control.source_manifest
                (bucket_name,object_key,etag,object_size,last_modified,schema_hash,
                 silver_run_id,pipeline_run_id,status,metadata)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'SUCCEEDED',%s::jsonb)
                ON CONFLICT (bucket_name,object_key) DO UPDATE SET
                etag=EXCLUDED.etag,object_size=EXCLUDED.object_size,
                last_modified=EXCLUDED.last_modified,schema_hash=EXCLUDED.schema_hash,
                silver_run_id=EXCLUDED.silver_run_id,pipeline_run_id=EXCLUDED.pipeline_run_id,
                processed_at=CURRENT_TIMESTAMP,status='SUCCEEDED',metadata=EXCLUDED.metadata""",
                (bucket,key,head["etag"],head["size"],head["last_modified"],schema_hash,
                 silver_id,run_id,json.dumps(metrics)))


def save_schema(bucket, key, metrics):
    schema_hash = metrics.get("source_schema_hash") or metrics.get("weather_schema_hash")
    schema_json = metrics.get("source_schema_json") or metrics.get("weather_schema_json")
    if not schema_hash or not schema_json:
        return
    with db() as conn:
        source_family = "weather" if key.startswith("raw/weather/") else "tlc"
        family_pattern = "raw/weather/%" if source_family == "weather" else "raw/tlc/%"
        old = conn.execute("""SELECT schema_hash FROM control.source_schema_history
            WHERE bucket_name=%s AND object_key LIKE %s
            ORDER BY last_seen_at DESC LIMIT 1""", (bucket,family_pattern)).fetchone()
        conn.execute("""INSERT INTO control.source_schema_history
            (bucket_name,object_key,schema_hash,schema_json) VALUES (%s,%s,%s,%s::jsonb)
            ON CONFLICT (bucket_name,object_key,schema_hash)
            DO UPDATE SET last_seen_at=CURRENT_TIMESTAMP""",
            (bucket,key,schema_hash,schema_json))
        if old and old[0] and old[0] != schema_hash:
            log_event(event="schema_drift_detected",bucket=bucket,key=key,
                      previous_schema_hash=old[0],new_schema_hash=schema_hash)


def cleanup_stale_trips(key, period, start_date, end_date):
    with db() as conn:
        conn.execute("""DELETE FROM warehouse.fact_trips f
            WHERE f.source_file=%s AND f.reporting_period=%s
              AND (%s::date IS NULL OR f.pickup_datetime::date >= %s::date)
              AND (%s::date IS NULL OR f.pickup_datetime::date <= %s::date)
              AND NOT EXISTS
            (SELECT 1 FROM staging.stg_trips s WHERE s.source_file=f.source_file
             AND s.reporting_period=f.reporting_period AND s.source_record_hash=f.source_record_hash)""",
            (key,period,start_date,start_date,end_date,end_date))


def cleanup_stale_weather(key, start_date=None, end_date=None):
    with db() as conn:
        conn.execute("""DELETE FROM warehouse.fact_weather_hourly f
            WHERE f.source_file=%s
              AND (%s::date IS NULL OR (SELECT full_date FROM warehouse.dim_date WHERE date_key=f.date_key) >= %s::date)
              AND (%s::date IS NULL OR (SELECT full_date FROM warehouse.dim_date WHERE date_key=f.date_key) <= %s::date)
              AND NOT EXISTS
            (SELECT 1 FROM staging.stg_weather_hourly s
             WHERE s.source_file=f.source_file AND s.source_record_hash=f.source_record_hash)""",
            (key,start_date,start_date,end_date,end_date))


def reconcile(run_id, period, metrics):
    with db() as conn:
        warehouse = conn.execute("""SELECT COUNT(*) FROM warehouse.fact_trips
            WHERE reporting_period=%s AND (%s::date IS NULL OR pickup_datetime::date >= %s::date)
              AND (%s::date IS NULL OR pickup_datetime::date <= %s::date)""",
            (period,os.getenv("TLC_RANGE_START_DATE"),os.getenv("TLC_RANGE_START_DATE"),
             os.getenv("TLC_RANGE_END_DATE"),os.getenv("TLC_RANGE_END_DATE"))).fetchone()[0]
        expected = metrics["silver_rows"]
        valid_partition = metrics["deduplicated_rows"] == expected + metrics["quarantine_rows"]
        weather_expected = metrics.get("weather_silver_rows")
        weather_actual = None
        if weather_expected is not None:
            if os.getenv("METROPULSE_MODE") == "backfill":
                weather_actual = conn.execute("""SELECT COUNT(*) FROM warehouse.fact_weather_hourly f
                    JOIN warehouse.dim_date d ON d.date_key=f.date_key
                    WHERE f.source_file=%s
                      AND d.full_date BETWEEN %s::date AND %s::date""",
                    (os.getenv("WEATHER_SOURCE_KEY", ""),os.getenv("TLC_RANGE_START_DATE"),
                     os.getenv("TLC_RANGE_END_DATE"))).fetchone()[0]
            else:
                weather_actual = conn.execute(
                    "SELECT COUNT(*) FROM warehouse.fact_weather_hourly WHERE source_file=%s",
                    (os.getenv("WEATHER_SOURCE_KEY", ""),)
                ).fetchone()[0]
        ok = reconciliation_matches(metrics["source_rows"],metrics["deduplicated_rows"],
            expected,metrics["quarantine_rows"],warehouse,weather_expected,weather_actual)
        conn.execute("""INSERT INTO control.data_reconciliation
            (run_id,reporting_period,source_rows,deduplicated_rows,silver_rows,
             quarantined_rows,warehouse_rows,weather_silver_rows,weather_warehouse_rows,reconciled)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (run_id,reporting_period) DO UPDATE SET
            source_rows=EXCLUDED.source_rows,deduplicated_rows=EXCLUDED.deduplicated_rows,
            silver_rows=EXCLUDED.silver_rows,quarantined_rows=EXCLUDED.quarantined_rows,
            warehouse_rows=EXCLUDED.warehouse_rows,
            weather_silver_rows=EXCLUDED.weather_silver_rows,
            weather_warehouse_rows=EXCLUDED.weather_warehouse_rows,
            reconciled=EXCLUDED.reconciled""",
            (run_id,period,metrics["source_rows"],metrics["deduplicated_rows"],
             expected,metrics["quarantine_rows"],warehouse,weather_expected,weather_actual,ok))
        if not ok:
            raise RuntimeError(f"Data reconciliation failed for {period}: silver={expected}, warehouse={warehouse}, deduplicated={metrics['deduplicated_rows']}, quarantine={metrics['quarantine_rows']}")


def finish(run_id, status, started, meta, error=None, failure_stage=None):
    elapsed = int((time.perf_counter()-started)*1000)
    with db() as conn:
        conn.execute("""UPDATE control.pipeline_runs SET status=%s,finished_at=CURRENT_TIMESTAMP,
            duration_ms=%s,failure_stage=%s,error_message=%s,metadata=metadata || %s::jsonb,
            source_row_count=COALESCE((%s::jsonb->>'source_rows')::bigint,source_row_count),
            silver_row_count=COALESCE((%s::jsonb->>'silver_rows')::bigint,silver_row_count),
            quarantined_row_count=COALESCE((%s::jsonb->>'quarantine_rows')::bigint,quarantined_row_count),
            warehouse_row_count=(SELECT COUNT(*) FROM warehouse.fact_trips f
                WHERE f.reporting_period=control.pipeline_runs.reporting_period
                  AND (control.pipeline_runs.run_mode <> 'backfill'
                       OR control.pipeline_runs.requested_start_date IS NULL
                       OR f.pickup_datetime::date >= control.pipeline_runs.requested_start_date)
                  AND (control.pipeline_runs.run_mode <> 'backfill'
                       OR control.pipeline_runs.requested_end_date IS NULL
                       OR f.pickup_datetime::date <= control.pipeline_runs.requested_end_date))
            WHERE run_id=%s""",
            (status,elapsed,failure_stage,error,json.dumps(meta),
             json.dumps(meta),json.dumps(meta),json.dumps(meta),run_id))
    log_event(run_id=run_id,status=status,duration_ms=elapsed)


def process_period(period, mode, start, end, count, weather_state):
    bucket=os.getenv("BRONZE_BUCKET","bronze")
    key=source_key_for(period,count)
    weather_key=os.getenv("WEATHER_SOURCE_KEY","raw/weather/open_meteo_nyc_2024-01-01_2024-03-31.json")
    force=mode=="backfill"
    silver_id=re.sub(r"[^A-Za-z0-9_-]","",f"{time.time_ns()}-{period}")
    started=time.perf_counter()
    run_id=create_run(period,mode,start,end,{"mode":mode,"source_key":key,
        "weather_source_key":weather_key,"silver_run_id":silver_id})
    current="source_discovery"
    metrics={"source_rows":0,"deduplicated_rows":0,"silver_rows":0,
             "quarantine_rows":0,"out_of_period_rows":0}
    pending_manifests=[]
    env=os.environ.copy()
    env.update({"TLC_REPORTING_PERIOD":period,"TLC_SOURCE_KEY":key,"SILVER_RUN_ID":silver_id,
        "METROPULSE_MODE":mode})
    if mode == "backfill":
        env["TLC_RANGE_START_DATE"] = start.isoformat()
        env["TLC_RANGE_END_DATE"] = end.isoformat()
        os.environ["TLC_RANGE_START_DATE"] = start.isoformat()
        os.environ["TLC_RANGE_END_DATE"] = end.isoformat()
    else:
        env.pop("TLC_RANGE_START_DATE", None)
        env.pop("TLC_RANGE_END_DATE", None)
        os.environ.pop("TLC_RANGE_START_DATE", None)
        os.environ.pop("TLC_RANGE_END_DATE", None)
    os.environ["METROPULSE_MODE"] = mode
    try:
        current="source_discovery"
        head=stage(run_id,"source_discovery",lambda:head_object(bucket,key))
        current="source_version_check"
        changed=source_changed(bucket,key,head,force)
        if "head" not in weather_state:
            current="weather_source_discovery"
            weather_state["head"]=stage(
                run_id,"weather_source_discovery",
                lambda:head_object(bucket,weather_key))
            current="weather_version_check"
            weather_state["changed"]=source_changed(bucket,weather_key,weather_state["head"],force)
        weather_changed=weather_state["changed"] and not weather_state.get("processed",False)
        if not changed and not weather_changed:
            stage(run_id,"incremental_source_check",lambda: {"status":"unchanged"})
            finish(run_id,"SUCCEEDED",started,{"skipped":True,"reason":"source_versions_unchanged"})
            return False
        if changed:
            current="bronze_to_silver"
            result=stage(run_id,current,lambda:spark("src.transformations.bronze_to_silver",env))
            metrics.update({k:result.get(k,0) for k in metrics})
            current="silver_to_staging"
            stage(run_id,current,lambda:spark("src.warehouse.load_silver_to_postgres",env))
            current="source_hash_reconciliation"
            stage(run_id,current,lambda:sql_file("sql/13_reconcile_source_hashes.sql",
                sql_scope(key,period,mode,start,end)))
            current="stale_fact_cleanup"
            stage(run_id,current,lambda:cleanup_stale_trips(key,period,
                os.getenv("TLC_RANGE_START_DATE"),os.getenv("TLC_RANGE_END_DATE")))
            current="load_trip_facts"
            stage(run_id,current,lambda:sql_file("sql/06_load_dimensions_fact.sql",
                sql_scope(key,period,mode,start,end)))
            maybe_test_failpoint("load_trip_facts")
            save_schema(bucket,key,result)
            if mode != "backfill":
                pending_manifests.append((bucket,key,head,silver_id,metrics.copy(),result.get("source_schema_hash")))
        else:
            with db() as conn:
                previous=conn.execute("""SELECT metadata FROM control.source_manifest
                    WHERE bucket_name=%s AND object_key=%s""",(bucket,key)).fetchone()
            metrics.update(previous[0] if previous else {})
        if weather_changed:
            current="weather_to_silver"
            weather_env=env.copy()
            result=stage(run_id,current,lambda:spark("src.transformation.weather_to_silver",weather_env))
            weather_state["silver_rows"]=result.get("weather_hourly_rows",0)
            metrics["weather_silver_rows"]=weather_state["silver_rows"]
            current="weather_to_staging"
            stage(run_id,current,lambda:spark("src.warehouse.load_weather_to_postgres",weather_env))
            current="weather_hash_reconciliation"
            stage(run_id,current,lambda:sql_file("sql/14_reconcile_weather_hashes.sql",
                sql_scope(weather_key,period,mode,start,end)))
            current="weather_stale_fact_cleanup"
            stage(run_id,current,lambda:cleanup_stale_weather(weather_key,
                start.isoformat() if mode == "backfill" else None,
                end.isoformat() if mode == "backfill" else None))
            current="weather_gold_load"
            stage(run_id,current,lambda:sql_file("sql/09_load_weather_gold.sql",
                sql_scope(weather_key,period,mode,start,end)))
            save_schema(bucket,weather_key,result)
            if mode != "backfill":
                pending_manifests.append((bucket,weather_key,weather_state["head"],silver_id,
                    {"weather_silver_rows":weather_state["silver_rows"]},result.get("weather_schema_hash")))
            weather_state["processed"]=True
        if weather_state.get("processed"):
            metrics["weather_silver_rows"]=weather_state["silver_rows"]
        if changed or weather_changed:
            if "weather_silver_rows" not in metrics:
                with db() as conn:
                    weather_manifest=conn.execute(
                        """SELECT metadata FROM control.source_manifest
                           WHERE bucket_name=%s AND object_key=%s""",
                        (bucket,weather_key)).fetchone()
                if weather_manifest:
                    metrics["weather_silver_rows"]=weather_manifest[0].get("weather_silver_rows")
            current="source_reconciliation"
            stage(run_id,current,lambda:reconcile(run_id,period,metrics))
        current="gold_views"
        stage(run_id,current,lambda:sql_file("sql/07_gold_views.sql"))
        finish(run_id,"SUCCEEDED",started,{"source_changed":changed,
            "weather_changed":weather_changed,"source_key":key,"silver_run_id":silver_id,**metrics})
        save_manifests(pending_manifests, run_id)
        return True
    except Exception as exc:
        finish(run_id,"FAILED",started,{"source_key":key,"silver_run_id":silver_id,**metrics},
               str(exc),current)
        raise


def main():
    setup_logging()
    parser=argparse.ArgumentParser()
    parser.add_argument("--mode",choices=("incremental","backfill"),default="incremental")
    parser.add_argument("--start-date",type=date.fromisoformat)
    parser.add_argument("--end-date",type=date.fromisoformat)
    args=parser.parse_args()
    configured=os.getenv("TLC_REPORTING_PERIOD","2024-01")
    start=args.start_date or date.fromisoformat(configured+"-01")
    if args.end_date:
        end=args.end_date
    elif args.start_date:
        end=args.start_date
    else:
        next_month=date(start.year+(start.month==12),1 if start.month==12 else start.month+1,1)
        end=date.fromordinal(next_month.toordinal()-1)
    periods=periods_between(start,end)
    log_event(event="batch_requested",mode=args.mode,start_date=start,end_date=end,periods=periods)
    run_command(["docker","compose","--env-file",".env","-f","infra/docker-compose.yml","up","-d"],"infrastructure")
    last=None
    for _ in range(30):
        try:
            with db(): break
        except Exception as exc:
            last=exc
            time.sleep(2)
    else: raise RuntimeError(f"PostgreSQL not ready: {last}")
    last_s3_error = None
    for _ in range(30):
        try:
            s3().list_buckets()
            break
        except Exception as exc:
            last_s3_error = exc
            time.sleep(2)
    else:
        raise RuntimeError(f"S3-compatible object storage not ready: {last_s3_error}")
    for migration in ["sql/00_schemas.sql","sql/01_dimensions.sql","sql/02_fact_trips.sql",
        "sql/03_control.sql","sql/04_seed_date_dimension.sql","sql/05_extend_staging_fact.sql",
        "sql/08_weather_fact.sql","sql/10_extend_date_dimension.sql","sql/12_extend_quality_flags.sql",
        "sql/15_reliability_control.sql"]:
        sql_file(migration)
    weather_state={}
    processed=sum(bool(process_period(p,args.mode,start,end,len(periods),weather_state)) for p in periods)
    log_event(event="batch_completed",processed_periods=processed,skipped_periods=len(periods)-processed)
    print("METROPULSE_BATCH_PIPELINE=SUCCESS")
    print(f"PROCESSED_PERIODS={processed}")
    print(f"SKIPPED_PERIODS={len(periods)-processed}")


if __name__=="__main__":
    try: main()
    except Exception:
        LOG.exception("event=batch_failed")
        raise
