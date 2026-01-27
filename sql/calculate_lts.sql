-- Calculate Level of Traffic Stress (LTS) for model network

-- ============================================================================
-- IMPORT LOOKUP TABLES FROM CSV
-- ============================================================================

-- LTS Lookup table (import from CSV)
DROP TABLE IF EXISTS output.lts_lookup CASCADE;
CREATE TABLE output.lts_lookup (
    row_index INT,
    description TEXT,
    min_lanes INT,
    max_lanes INT,
    min_speed INT,
    max_speed INT,
    is_residential BOOLEAN,
    no_facility INT,
    signed_route INT,
    sharrows INT,
    bike_lane INT,
    buffered INT,
    protected INT,
    off_road INT,
    opposite INT
);

-- Import the CSV from lookups folder
\copy output.lts_lookup FROM 'lookups/lts_lookup.csv' WITH (FORMAT csv, HEADER true);

-- Bike facility lookup table (import from CSV)
DROP TABLE IF EXISTS output.bike_facility_lookup CASCADE;
CREATE TABLE output.bike_facility_lookup (
    facility_code INT,
    facility_name TEXT,
    column_name TEXT
);

\copy output.bike_facility_lookup FROM 'lookups/bike_facility_lookup.csv' WITH (FORMAT csv, HEADER true);

-- ============================================================================
-- SPEED PARSING VIEW
-- ============================================================================

DROP VIEW IF EXISTS output.model_network_with_parsed_speed CASCADE;
CREATE VIEW output.model_network_with_parsed_speed AS
SELECT
  *,
  -- Parse model speed from vcur_prt~2 field (format: "25mph" or "25")
  CASE
    WHEN "vcur_prt~2" IS NOT NULL THEN
      (regexp_match("vcur_prt~2", '(\d+)'))[1]::numeric
    ELSE NULL
  END as model_speed_mph,
  -- When both speeds available: use higher of DOT speed vs model speed
  -- When only one available: use that one
  CASE
    WHEN posted_speed IS NOT NULL AND "vcur_prt~2" IS NOT NULL THEN
      GREATEST(posted_speed, (regexp_match("vcur_prt~2", '(\d+)'))[1]::numeric)
    WHEN posted_speed IS NOT NULL THEN posted_speed
    WHEN "vcur_prt~2" IS NOT NULL THEN (regexp_match("vcur_prt~2", '(\d+)'))[1]::numeric
    ELSE NULL
  END as speed_mph,
  -- Track actual source used
  CASE
    WHEN posted_speed IS NOT NULL AND "vcur_prt~2" IS NOT NULL THEN
      CASE
        WHEN posted_speed > (regexp_match("vcur_prt~2", '(\d+)'))[1]::numeric THEN speed_source
        WHEN posted_speed < (regexp_match("vcur_prt~2", '(\d+)'))[1]::numeric THEN 'model'
        ELSE speed_source
      END
    WHEN posted_speed IS NOT NULL THEN speed_source
    WHEN "vcur_prt~2" IS NOT NULL THEN 'model'
    ELSE NULL
  END as final_speed_source
FROM output.model_network_with_speed;

-- ============================================================================
-- LTS CALCULATION
-- ============================================================================

DROP TABLE IF EXISTS output.model_network_with_lts CASCADE;
CREATE TABLE output.model_network_with_lts AS
WITH network_data AS (
  SELECT
    gid,
    no,
    fromnodeno,
    tonodeno,
    typeno,
    length,
    "bike_fac~1" as bike_facility_code,
    rise_run as slope,
    "county_c~3" as county_code,
    numlanes + "reversel~4" as totnumlanes,
    speed_mph as vehiclespeed,
    numlanes,
    final_speed_source,
    geom
  FROM output.model_network_with_parsed_speed
  -- Exclude non-road link types
  WHERE NOT (typeno::int BETWEEN 0 AND 6
      OR typeno::int BETWEEN 10 AND 19
      OR typeno::int BETWEEN 80 AND 99)
),
with_lts AS (
  SELECT
    n.*,
    bf.facility_name as bike_facility,
    -- Lookup LTS from the CSV-imported table
    CASE bf.column_name
      WHEN 'no_facility' THEN lts.no_facility
      WHEN 'signed_route' THEN lts.signed_route
      WHEN 'sharrows' THEN lts.sharrows
      WHEN 'bike_lane' THEN lts.bike_lane
      WHEN 'buffered' THEN lts.buffered
      WHEN 'protected' THEN lts.protected
      WHEN 'off_road' THEN lts.off_road
      WHEN 'opposite' THEN lts.opposite
      ELSE -1
    END as lts
  FROM network_data n
  -- Join to bike facility lookup
  LEFT JOIN output.bike_facility_lookup bf
    ON n.bike_facility_code = bf.facility_code
  -- Join to LTS lookup based on lanes, speed, and residential status
  LEFT JOIN output.lts_lookup lts ON (
    -- Residential roads (typeno 72 or 79) with 1-2 lanes
    CASE
      WHEN n.typeno IN ('72', '79') AND n.numlanes IN (1, 2) THEN
        lts.is_residential = TRUE
        AND n.numlanes BETWEEN lts.min_lanes AND lts.max_lanes
        AND n.vehiclespeed BETWEEN lts.min_speed AND lts.max_speed
      -- All other roads
      ELSE
        lts.is_residential = FALSE
        AND n.numlanes BETWEEN lts.min_lanes AND lts.max_lanes
        AND n.vehiclespeed BETWEEN lts.min_speed AND lts.max_speed
    END
  )
)
SELECT
  gid,
  no,
  fromnodeno,
  tonodeno,
  typeno,
  length,
  bike_facility,
  slope,
  county_code,
  totnumlanes,
  vehiclespeed,
  numlanes,
  final_speed_source,
  lts,
  geom
FROM with_lts
WHERE lts NOT IN (-1, -2);

-- Create spatial index
CREATE INDEX model_network_with_lts_geom_idx ON output.model_network_with_lts USING GIST (geom);

-- Create index on LTS for filtering
CREATE INDEX model_network_with_lts_lts_idx ON output.model_network_with_lts (lts);

-- ============================================================================
-- SUMMARY STATISTICS
-- ============================================================================

SELECT 'LTS Calculation Summary' as summary;

SELECT
  lts,
  CASE
    WHEN lts = 1 THEN 'LTS 1 (Low stress)'
    WHEN lts = 2 THEN 'LTS 2 (Low-moderate stress)'
    WHEN lts = 3 THEN 'LTS 3 (Moderate stress)'
    WHEN lts = 4 THEN 'LTS 4 (High stress)'
    ELSE 'Unknown'
  END as description,
  COUNT(*) as segment_count,
  ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) as percentage,
  ROUND(AVG(vehiclespeed), 1) as avg_speed_mph,
  ROUND(AVG(numlanes), 1) as avg_lanes
FROM output.model_network_with_lts
GROUP BY lts
ORDER BY lts;

SELECT 'Speed Data Source' as source;

SELECT
  COALESCE(final_speed_source, 'No speed data') as speed_source,
  COUNT(*) as count,
  ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) as percentage
FROM output.model_network_with_lts
GROUP BY final_speed_source
ORDER BY count DESC;

-- Verify lookup table contents
SELECT 'LTS Lookup Table' as info;
SELECT * FROM output.lts_lookup ORDER BY row_index;

SELECT 'Bike Facility Lookup' as info;
SELECT * FROM output.bike_facility_lookup ORDER BY facility_code;
