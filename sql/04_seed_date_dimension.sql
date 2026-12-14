INSERT INTO warehouse.dim_date (
    date_key, full_date, day_of_week, day_name, day_of_month, day_of_year,
    week_of_year, month_number, month_name, quarter_number, calendar_year,
    is_weekend, is_month_start, is_month_end
)
SELECT
    TO_CHAR(d::date, 'YYYYMMDD')::INTEGER,
    d::date,
    EXTRACT(ISODOW FROM d)::SMALLINT,
    TO_CHAR(d, 'FMDay'),
    EXTRACT(DAY FROM d)::SMALLINT,
    EXTRACT(DOY FROM d)::SMALLINT,
    EXTRACT(WEEK FROM d)::SMALLINT,
    EXTRACT(MONTH FROM d)::SMALLINT,
    TO_CHAR(d, 'FMMonth'),
    EXTRACT(QUARTER FROM d)::SMALLINT,
    EXTRACT(YEAR FROM d)::SMALLINT,
    EXTRACT(ISODOW FROM d) IN (6, 7),
    EXTRACT(DAY FROM d) = 1,
    (d::date = (DATE_TRUNC('month', d) + INTERVAL '1 month - 1 day')::date)
FROM GENERATE_SERIES(DATE '2009-01-01', DATE '2035-12-31', INTERVAL '1 day') AS series(d)
ON CONFLICT (date_key) DO NOTHING;
