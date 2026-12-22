-- Flights Over India: warehouse tables (PostgreSQL)

CREATE TABLE IF NOT EXISTS dim_airport (
    iata        CHAR(3) PRIMARY KEY,
    name        TEXT,
    city        TEXT,
    latitude    DOUBLE PRECISION,
    longitude   DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS dim_airline (
    airline_icao CHAR(3) PRIMARY KEY,
    airline_name TEXT
);

INSERT INTO dim_airline VALUES
  ('IGO','IndiGo'), ('AIC','Air India'), ('AXB','Air India Express'),
  ('AKJ','Akasa Air'), ('SEJ','SpiceJet'), ('LLR','Alliance Air'),
  ('FLG','Fly91'), ('UAE','Emirates'), ('QTR','Qatar Airways'),
  ('ETD','Etihad'), ('SIA','Singapore Airlines'), ('BAW','British Airways')
ON CONFLICT (airline_icao) DO NOTHING;

-- One row per detected flight (grain: aircraft x continuous signal)
CREATE TABLE IF NOT EXISTS fact_flight (
    flight_id       TEXT PRIMARY KEY,
    flight_date     DATE NOT NULL,
    icao24          TEXT NOT NULL,
    callsign        TEXT,
    airline_icao    CHAR(3),
    origin_country  TEXT,
    first_seen      TIMESTAMPTZ NOT NULL,
    last_seen       TIMESTAMPTZ NOT NULL,
    duration_min    INT,
    origin_airport  CHAR(3) REFERENCES dim_airport(iata),
    dest_airport    CHAR(3) REFERENCES dim_airport(iata),
    route           TEXT,
    n_positions     INT,
    max_altitude_m  DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS ix_fact_flight_date  ON fact_flight (flight_date);
CREATE INDEX IF NOT EXISTS ix_fact_flight_route ON fact_flight (route);

-- Every load is recorded here (auditing / debugging)
CREATE TABLE IF NOT EXISTS etl_load_log (
    load_id      SERIAL PRIMARY KEY,
    flight_date  DATE,
    rows_loaded  INT,
    loaded_at    TIMESTAMPTZ DEFAULT now()
);