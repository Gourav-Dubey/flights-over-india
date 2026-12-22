-- Flights Over India: analytics views (times shown in IST)

-- 1) Busiest routes
CREATE OR REPLACE VIEW v_busiest_routes AS
SELECT route,
       COUNT(*)                      AS flights,
       ROUND(AVG(duration_min))      AS avg_duration_min,
       COUNT(DISTINCT flight_date)   AS days_observed
FROM fact_flight
WHERE route IS NOT NULL
GROUP BY route
ORDER BY flights DESC;

-- 2) Departures per airport by hour of day (IST)
CREATE OR REPLACE VIEW v_airport_hourly_departures AS
SELECT origin_airport AS airport,
       EXTRACT(HOUR FROM first_seen AT TIME ZONE 'Asia/Kolkata')::INT AS hour_ist,
       COUNT(*) AS departures
FROM fact_flight
WHERE origin_airport IS NOT NULL
GROUP BY 1, 2;

-- 3) Weekday vs weekend: average flights per day for each route
CREATE OR REPLACE VIEW v_weekday_vs_weekend AS
WITH daily AS (
    SELECT route, flight_date,
           CASE WHEN EXTRACT(ISODOW FROM flight_date) IN (6, 7)
                THEN 'weekend' ELSE 'weekday' END AS day_type,
           COUNT(*) AS flights
    FROM fact_flight
    WHERE route IS NOT NULL
    GROUP BY route, flight_date
)
SELECT route, day_type, ROUND(AVG(flights), 1) AS avg_flights_per_day
FROM daily
GROUP BY route, day_type;

-- 4) Airline share of flights with a known route
CREATE OR REPLACE VIEW v_airline_share AS
SELECT COALESCE(a.airline_name, f.airline_icao, 'Unknown') AS airline,
       COUNT(*) AS flights,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
FROM fact_flight f
LEFT JOIN dim_airline a ON a.airline_icao = f.airline_icao
WHERE f.route IS NOT NULL
GROUP BY 1
ORDER BY flights DESC;

-- 5) Data coverage check: how many flights got a route each day
CREATE OR REPLACE VIEW v_daily_coverage AS
SELECT flight_date,
       COUNT(*)                                   AS flights_detected,
       COUNT(route)                               AS flights_with_route,
       ROUND(100.0 * COUNT(route) / COUNT(*), 1)  AS route_coverage_pct
FROM fact_flight
GROUP BY flight_date
ORDER BY flight_date;