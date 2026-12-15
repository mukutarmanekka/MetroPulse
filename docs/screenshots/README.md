# Dashboard sample images

These static previews are rendered from the current PostgreSQL Gold views for
repository documentation. They are not browser captures of the interactive
Streamlit application; the application itself remains available through
scripts/run_dashboard.ps1.

## Mobility overview

![MetroPulse mobility overview](dashboard-overview.png)

The overview uses actual January 2024 warehouse aggregates for trip volume,
revenue, passenger count, average duration, daily demand, and hourly demand.

## Pickup-zone analysis

![MetroPulse pickup-zone analysis](dashboard-zone-analysis.png)

The zone view uses the ten highest-volume pickup zones from
gold.zone_demand_summary.

## Regenerating the sample pages

With the local warehouse running and .env configured:

    python scripts/render_dashboard_samples.py

The script writes HTML previews from the live Gold views. The checked-in PNG
files were rendered from those generated pages with a Chromium-based browser.
