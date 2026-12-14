-- MetroPulse warehouse namespaces.
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS control;

COMMENT ON SCHEMA staging IS 'Transient landing area for validated Silver records.';
COMMENT ON SCHEMA warehouse IS 'Dimensional model and analytics-ready warehouse tables.';
COMMENT ON SCHEMA control IS 'Pipeline batches, run metadata, and operational state.';
