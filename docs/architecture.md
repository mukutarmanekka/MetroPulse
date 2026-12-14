# MetroPulse architecture

## High-level flow

NYC TLC source files -> ingestion -> MinIO Bronze -> PySpark transformations
-> MinIO Silver -> PostgreSQL staging -> dimensional warehouse -> Gold analytics.

## Storage responsibilities

- MinIO stores source-aligned Bronze objects and validated Silver Parquet data.
- PostgreSQL stores staging data, dimensional warehouse tables, and pipeline
  control metadata.
- Parquet is the columnar storage format for the lake layers.

## Medallion layers

### Bronze
Source files are retained with minimal alteration and source lineage.

### Silver
Records are schema-checked, typed, enriched with taxi-zone attributes, and
annotated with quality flags. Structurally invalid records are quarantined.
Unusual but structurally valid values remain available with anomaly flags.

### Gold
The warehouse exposes a trip-level fact table and dimensions for date, hour,
taxi zone, vendor, payment type, and rate code. Aggregate marts support demand,
revenue, geography, and data-quality analysis.

## Warehouse grain

The intended grain of warehouse.fact_trips is one row per TLC trip record.

## Local infrastructure

Docker Compose provisions PostgreSQL and MinIO. Spark can run locally against
the S3A endpoint during development. A distributed Spark cluster is a later
deployment option, not a prerequisite for the first local milestone.
