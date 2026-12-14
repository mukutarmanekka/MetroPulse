# MetroPulse data quality rules

## Core principles

- Preserve immutable source files in Bronze.
- Deduplicate exact source-row duplicates using a deterministic source hash.
- Quarantine structural failures; do not silently delete unusual financial or distance values.
- Keep source lineage, reporting period, and processing metadata.
- Separate out-of-period trips from in-period analytics while retaining them for audit.

## Structural validation

A record is quarantined when:
- Pickup or drop-off timestamp is missing or cannot be parsed.
- Drop-off occurs before pickup.
- Pickup or drop-off location ID is missing.
- A pickup or drop-off location ID cannot be resolved in the TLC zone lookup.

## Anomaly flags (retained in Silver and the warehouse)

- Trip distance less than or equal to zero: suspicious.
- Trip distance greater than 100 miles: suspicious.
- Trip distance greater than 1,000 miles: extreme.
- Negative or missing fare: financial anomaly.
- Negative or missing total amount: financial anomaly.

Negative fares and totals are preserved exactly as sourced and flagged; they are not
replaced with zero and are not discarded.

## Reporting-period handling

Use pickup date to assign the reporting period. Records whose pickup month differs
from the requested reporting period are written to a separate Silver
`out_of_period` output and marked with `is_reporting_period_anomaly`.
Gold mobility views exclude those records from in-period reporting, while the
warehouse retains them for audit and reconciliation.

## Deduplication

Exact duplicate source records are identified by SHA-256 over the source columns.
Only one copy is retained in Silver. The source Bronze object remains unchanged.

## Auditability

Every run should record the reporting period, source object keys, rule version,
input count, deduplicated count, Silver count, quarantine count, out-of-period
count, and final status.
