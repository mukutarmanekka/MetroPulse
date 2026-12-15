from pathlib import Path
import os
from dotenv import load_dotenv
import psycopg

root = Path(r"E:\Codes\Projects\MetroPulse")
load_dotenv(root / ".env")
db = dict(host=os.getenv("POSTGRES_HOST", "localhost"), port=int(os.getenv("POSTGRES_PORT", "5433")), dbname=os.getenv("POSTGRES_DB", "metropulse"), user=os.getenv("POSTGRES_USER", "metropulse"), password=os.getenv("POSTGRES_PASSWORD", ""))
with psycopg.connect(**db) as conn, conn.cursor() as cur:
    cur.execute("SELECT pickup_date, trip_count, total_revenue, passenger_count, avg_trip_duration_minutes FROM gold.daily_mobility_summary ORDER BY pickup_date")
    daily = cur.fetchall()
    cur.execute("SELECT pickup_hour, SUM(trip_count) FROM gold.hourly_demand_summary GROUP BY pickup_hour ORDER BY pickup_hour")
    hourly = cur.fetchall()
    cur.execute("SELECT zone, borough, pickup_trip_count FROM gold.zone_demand_summary ORDER BY pickup_trip_count DESC LIMIT 10")
    zones = cur.fetchall()
    cur.execute("SELECT COUNT(*) FROM warehouse.fact_trips")
    total_trips = cur.fetchone()[0]

def svg_line(values, width=900, height=260):
    vals = [float(x) for x in values]
    lo, hi = min(vals), max(vals)
    pts = []
    for i, v in enumerate(vals):
        x = 24 + i * (width - 48) / max(1, len(vals)-1)
        y = height - 24 - ((v-lo)/(hi-lo or 1)) * (height-48)
        pts.append(f"{x:.1f},{y:.1f}")
    points = " ".join(pts)
    return f'<svg viewBox="0 0 {width} {height}"><polyline points="{points}" fill="none" stroke="#62b6cb" stroke-width="4" stroke-linecap="round" stroke-linejoin="round"/></svg>'

def svg_bars(rows, width=900, height=260):
    values=[float(r[1]) for r in rows]
    maxv=max(values) or 1
    gap=8
    bw=(width-48)/len(rows)-gap
    rects=[]
    for i,row in enumerate(rows):
        h=(height-70)*values[i]/maxv
        x=24+i*(bw+gap)
        y=height-38-h
        rects.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bw:.1f}" height="{h:.1f}" rx="5" fill="#62b6cb"><title>{row[0]}: {values[i]:,.0f}</title></rect>')
    return f'<svg viewBox="0 0 {width} {height}">{"".join(rects)}</svg>'

trips_by_day=[r[1] for r in daily]
revenue=sum(float(r[2] or 0) for r in daily)
passengers=sum(int(r[3] or 0) for r in daily)
avg_duration=sum(float(r[4] or 0) for r in daily)/max(1,len(daily))
hours=[(int(r[0]),int(r[1])) for r in hourly]
zone_rows=[(str(r[0]),str(r[1]),int(r[2])) for r in zones]

def page(subtitle, body):
    return f"""<!doctype html><html><head><meta charset="utf-8"><style>
    *{{box-sizing:border-box}}body{{margin:0;background:#0d1724;color:#e9f0f5;font:16px Segoe UI,Arial,sans-serif;padding:34px}}
    header{{display:flex;justify-content:space-between;align-items:center;margin-bottom:28px}}
    h1{{font-size:34px;margin:0 0 6px}}p{{color:#9eb2c5;margin:0}}.tag{{border:1px solid #294257;padding:9px 14px;border-radius:20px;color:#9ed8e4}}
    .grid{{display:grid;grid-template-columns:repeat(4,1fr);gap:16px;margin-bottom:18px}}
    .card{{background:#142638;border:1px solid #233d52;border-radius:14px;padding:20px}}
    .metric{{font-size:30px;font-weight:700;margin-top:8px}}.muted{{color:#9eb2c5;font-size:13px;text-transform:uppercase;letter-spacing:1px}}
    .twocol{{display:grid;grid-template-columns:1fr 1fr;gap:18px}}h2{{font-size:18px;margin:0 0 16px}}
    svg{{width:100%;height:auto;display:block;margin-top:10px}}.foot{{margin-top:22px;color:#7890a6;font-size:12px}}
    table{{width:100%;border-collapse:collapse}}td{{padding:9px;border-bottom:1px solid #284052}}
    td:last-child{{text-align:right}}
    </style></head><body><header><div><h1>MetroPulse</h1><p>{subtitle}</p></div><div class="tag">JAN 2024 · GOLD WAREHOUSE</div></header>{body}
    <div class="foot">Sample visual rendered from the local PostgreSQL Gold views · MetroPulse</div></body></html>"""

kpis=f"""<div class="grid">
<div class="card"><div class="muted">Total trips</div><div class="metric">{total_trips:,.0f}</div></div>
<div class="card"><div class="muted">Revenue</div><div class="metric">USD {revenue:,.0f}</div></div>
<div class="card"><div class="muted">Passengers</div><div class="metric">{passengers:,.0f}</div></div>
<div class="card"><div class="muted">Avg. trip duration</div><div class="metric">{avg_duration:.1f} min</div></div>
</div>"""
overview=kpis+f"""<div class="twocol">
<div class="card"><h2>Daily trip demand</h2>{svg_line(trips_by_day)}<p>Daily trips across the selected reporting period</p></div>
<div class="card"><h2>Hourly demand</h2>{svg_bars(hours)}<p>Trips grouped by pickup hour</p></div>
</div>"""
rows="".join(f"<tr><td>{z[0]}</td><td>{z[1]}</td><td>{z[2]:,}</td></tr>" for z in zone_rows)
zones_view=f"""<div class="twocol">
<div class="card"><h2>Top pickup zones</h2>{svg_bars([(z[0],z[2]) for z in zone_rows])}</div>
<div class="card"><h2>Highest-volume pickup zones</h2><table><tr><td><b>Zone</b></td><td><b>Borough</b></td><td><b>Trips</b></td></tr>{rows}</table></div>
</div>"""
out=root/"docs"/"screenshots"
out.mkdir(parents=True,exist_ok=True)
(out/"overview-preview.html").write_text(page("Urban mobility analytics · NYC TLC Yellow Taxi + hourly weather",overview),encoding="utf-8")
(out/"zone-analysis-preview.html").write_text(page("Pickup-zone demand analysis",kpis+zones_view),encoding="utf-8")
print("Generated sample pages from Gold views:", len(daily), "daily rows,", len(hours), "hour buckets,", len(zone_rows), "zones")
