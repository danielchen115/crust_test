DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = 'public' AND table_name = 'conditions') THEN
        CREATE TABLE public.conditions (
          "time"        TIMESTAMPTZ       NOT NULL,
          location      TEXT              NOT NULL,
          temperature   DOUBLE PRECISION  NULL,
          humidity      DOUBLE PRECISION  NULL
        );
        PERFORM create_hypertable('public.conditions', 'time', if_not_exists => TRUE);
    END IF;
END$$;

CREATE INDEX IF NOT EXISTS idx_conditions_time_location ON conditions ("time", location);
CREATE INDEX IF NOT EXISTS idx_conditions_location_time_desc ON conditions (location, "time" DESC);