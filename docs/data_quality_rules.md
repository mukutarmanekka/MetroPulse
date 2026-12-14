# MetroPulse data quality rules

## Principles

- Preserve source lineage and original source values.
- Do not silently discard records because a value looks unusual.
- Separate structural invalidity from analytical anomalies.
- Make every exclusion or quarantine decision observable.
- Keep rules versioned and documented.

## Structural validation

A trip is structurally invalid when required pickup/drop-off timestamps or
pickup/drop-off location identifiers are missing or cannot be parsed.

Structurally invalid records go to the Silver quarantine output.

## Anomaly flags

The initial implementation flags, but does not automatically delete:

- Negative, null, or unusually large trip distances.
- Negative, null, or unusually large fare amounts.
- Unmapped pickup or drop-off taxi zones.
- Unusual trip durations and timestamp ordering.

Thresholds are provisional and must be reviewed against the TLC data dictionary
before being treated as production rules.

## Source-specific handling

- Preserve source financial values.
- Preserve additional source columns, including request_source when present.
- Keep TLC LocationID 264 and 265 as source members.
- Do not collapse source value 99 into NULL for rate-code handling.
- Map missing and unmapped dimension members explicitly in the warehouse.

## Auditability

Every run should record its reporting period, input object keys, rule version,
row counts, quarantine count, start/end timestamps, and final status.
