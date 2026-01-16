-- Conflate PennDOT and NJDOT speed data to model network
-- Approach: Point-based conflation with overlap percentage matching
-- Uses EPSG:26918 (UTM 18N) for all spatial operations (meters)
-- Based on DVRPC CMP model conflation methodology

-- Create schema for conflation work
CREATE SCHEMA IF NOT EXISTS conflation;

-- ============================================================================
-- MODEL NETWORK - CREATE POINT ARRAY
-- ============================================================================

-- Create points every 4 meters along model network segments
-- Using UTM 18N (EPSG:26918) for accurate meter-based calculations
DROP MATERIALIZED VIEW IF EXISTS conflation.model_pts CASCADE;
CREATE MATERIALIZED VIEW conflation.model_pts AS
WITH transformed AS (
  SELECT gid, no, ST_Transform(ST_LineMerge((ST_Dump(geom)).geom), 26918) as geom_utm
  FROM model_network
)
SELECT
  row_number() OVER (ORDER BY gid, n) as pt_id,
  gid as model_id,
  no,
  n as pt_seq,
  ST_LineInterpolatePoint(geom_utm, LEAST(n * (4.0 / NULLIF(ST_Length(geom_utm), 0)), 1.0)) as geom
FROM transformed
CROSS JOIN LATERAL generate_series(0, CEIL(ST_Length(geom_utm) / 4.0)::int) as n
WHERE ST_Length(geom_utm) > 0;

CREATE INDEX idx_model_pts_geom ON conflation.model_pts USING GIST (geom);
CREATE INDEX idx_model_pts_model_id ON conflation.model_pts (model_id);

-- ============================================================================
-- PENNDOT SPEED DATA - CREATE POINT ARRAY
-- ============================================================================

-- Create points every 4 meters along PennDOT segments
DROP MATERIALIZED VIEW IF EXISTS conflation.penndot_pts CASCADE;
CREATE MATERIALIZED VIEW conflation.penndot_pts AS
WITH transformed AS (
  SELECT "OBJECTID", "SPEED_LIMIT",
         ST_Transform(ST_LineMerge((ST_Dump(geometry)).geom), 26918) as geom_utm
  FROM penndot_roads
  WHERE "SPEED_LIMIT" IS NOT NULL AND "SPEED_LIMIT" > 0
)
SELECT
  row_number() OVER (ORDER BY "OBJECTID", n) as pt_id,
  "OBJECTID" as penndot_id,
  "SPEED_LIMIT" as speed_mph,
  n as pt_seq,
  ST_LineInterpolatePoint(geom_utm, LEAST(n * (4.0 / NULLIF(ST_Length(geom_utm), 0)), 1.0)) as geom
FROM transformed
CROSS JOIN LATERAL generate_series(0, CEIL(ST_Length(geom_utm) / 4.0)::int) as n
WHERE ST_Length(geom_utm) > 0;

CREATE INDEX idx_penndot_pts_geom ON conflation.penndot_pts USING GIST (geom);
CREATE INDEX idx_penndot_pts_penndot_id ON conflation.penndot_pts (penndot_id);

-- ============================================================================
-- NJDOT SPEED DATA - CREATE POINT ARRAY
-- ============================================================================

-- Create points every 4 meters along NJDOT speed geometries
-- NOTE: Requires njdot_speed_geometries materialized view (run njdot_speed_to_geometry.sql first)
DROP MATERIALIZED VIEW IF EXISTS conflation.njdot_pts CASCADE;
CREATE MATERIALIZED VIEW conflation.njdot_pts AS
WITH transformed AS (
  SELECT gid, sri, road_sri, speed_limit, route_segment,
         ST_Transform(ST_LineMerge((ST_Dump(geom)).geom), 26918) as geom_utm
  FROM njdot_speed_geometries
  WHERE speed_limit IS NOT NULL AND speed_limit > 0
)
SELECT
  row_number() OVER (ORDER BY gid, n) as pt_id,
  gid as njdot_id,
  sri,
  road_sri,
  speed_limit as speed_mph,
  route_segment,
  n as pt_seq,
  ST_LineInterpolatePoint(geom_utm, LEAST(n * (4.0 / NULLIF(ST_Length(geom_utm), 0)), 1.0)) as geom
FROM transformed
CROSS JOIN LATERAL generate_series(0, CEIL(ST_Length(geom_utm) / 4.0)::int) as n
WHERE ST_Length(geom_utm) > 0;

CREATE INDEX idx_njdot_pts_geom ON conflation.njdot_pts USING GIST (geom);
CREATE INDEX idx_njdot_pts_njdot_id ON conflation.njdot_pts (njdot_id);

-- ============================================================================
-- POINT MATCHING - Model Points to Speed Data Points
-- ============================================================================

-- Match model points to NJDOT points within 15 meters
-- All geometries are in EPSG:26918 (meters), so ST_DWithin uses meters directly
DROP MATERIALIZED VIEW IF EXISTS conflation.model_to_njdot_pt_match CASCADE;
CREATE MATERIALIZED VIEW conflation.model_to_njdot_pt_match AS
SELECT DISTINCT ON (m.pt_id)
  m.pt_id as model_pt_id,
  m.model_id,
  n.njdot_id,
  n.speed_mph,
  n.sri,
  n.route_segment,
  ST_Distance(m.geom, n.geom) as distance_m
FROM conflation.model_pts m
JOIN conflation.njdot_pts n
  ON ST_DWithin(m.geom, n.geom, 15)
ORDER BY m.pt_id, ST_Distance(m.geom, n.geom);

CREATE INDEX idx_model_njdot_match_model_id ON conflation.model_to_njdot_pt_match (model_id);

-- Match model points to PennDOT points within 15 meters
DROP MATERIALIZED VIEW IF EXISTS conflation.model_to_penndot_pt_match CASCADE;
CREATE MATERIALIZED VIEW conflation.model_to_penndot_pt_match AS
SELECT DISTINCT ON (m.pt_id)
  m.pt_id as model_pt_id,
  m.model_id,
  p.penndot_id,
  p.speed_mph,
  ST_Distance(m.geom, p.geom) as distance_m
FROM conflation.model_pts m
JOIN conflation.penndot_pts p
  ON ST_DWithin(m.geom, p.geom, 15)
ORDER BY m.pt_id, ST_Distance(m.geom, p.geom);

CREATE INDEX idx_model_penndot_match_model_id ON conflation.model_to_penndot_pt_match (model_id);

-- ============================================================================
-- AGGREGATE MATCHES - Count points and calculate overlap percentage
-- ============================================================================

-- Count total points per model segment
DROP VIEW IF EXISTS conflation.model_total_pts CASCADE;
CREATE VIEW conflation.model_total_pts AS
SELECT
  model_id,
  COUNT(*) as total_pts
FROM conflation.model_pts
GROUP BY model_id;

-- Count NJDOT matches per model segment and speed source, find best match
DROP VIEW IF EXISTS conflation.njdot_match_counts CASCADE;
CREATE VIEW conflation.njdot_match_counts AS
SELECT
  model_id,
  njdot_id,
  speed_mph,
  sri,
  route_segment,
  COUNT(*) as matched_pts,
  ROUND(AVG(distance_m)::numeric, 2) as avg_distance_m
FROM conflation.model_to_njdot_pt_match
GROUP BY model_id, njdot_id, speed_mph, sri, route_segment;

-- Find best NJDOT match per model segment (most overlapping points)
DROP VIEW IF EXISTS conflation.njdot_best_match CASCADE;
CREATE VIEW conflation.njdot_best_match AS
SELECT DISTINCT ON (nc.model_id)
  nc.model_id,
  nc.njdot_id,
  nc.speed_mph,
  nc.sri,
  nc.route_segment,
  nc.matched_pts,
  tp.total_pts,
  ROUND((nc.matched_pts::numeric / tp.total_pts::numeric) * 100, 1) as pct_match,
  nc.avg_distance_m
FROM conflation.njdot_match_counts nc
JOIN conflation.model_total_pts tp ON nc.model_id = tp.model_id
ORDER BY nc.model_id, nc.matched_pts DESC;

-- Count PennDOT matches per model segment and speed source, find best match
DROP VIEW IF EXISTS conflation.penndot_match_counts CASCADE;
CREATE VIEW conflation.penndot_match_counts AS
SELECT
  model_id,
  penndot_id,
  speed_mph,
  COUNT(*) as matched_pts,
  ROUND(AVG(distance_m)::numeric, 2) as avg_distance_m
FROM conflation.model_to_penndot_pt_match
GROUP BY model_id, penndot_id, speed_mph;

-- Find best PennDOT match per model segment (most overlapping points)
DROP VIEW IF EXISTS conflation.penndot_best_match CASCADE;
CREATE VIEW conflation.penndot_best_match AS
SELECT DISTINCT ON (pc.model_id)
  pc.model_id,
  pc.penndot_id,
  pc.speed_mph,
  pc.matched_pts,
  tp.total_pts,
  ROUND((pc.matched_pts::numeric / tp.total_pts::numeric) * 100, 1) as pct_match,
  pc.avg_distance_m
FROM conflation.penndot_match_counts pc
JOIN conflation.model_total_pts tp ON pc.model_id = tp.model_id
ORDER BY pc.model_id, pc.matched_pts DESC;

-- ============================================================================
-- COMBINE MATCHES - Priority: NJDOT > PennDOT
-- ============================================================================

DROP TABLE IF EXISTS conflation.model_with_speed CASCADE;
CREATE TABLE conflation.model_with_speed AS
SELECT
  m.gid as model_id,
  m.no,
  m.geom,
  COALESCE(nj.speed_mph, pa.speed_mph) as speed_mph,
  CASE
    WHEN nj.speed_mph IS NOT NULL THEN 'njdot'
    WHEN pa.speed_mph IS NOT NULL THEN 'penndot'
    ELSE NULL
  END as source,
  COALESCE(nj.njdot_id::text, pa.penndot_id::text) as source_id,
  COALESCE(nj.matched_pts, pa.matched_pts) as matched_pts,
  COALESCE(nj.total_pts, pa.total_pts) as total_pts,
  COALESCE(nj.pct_match, pa.pct_match) as pct_match,
  COALESCE(nj.avg_distance_m, pa.avg_distance_m) as avg_distance_m,
  nj.sri as njdot_sri,
  nj.route_segment as njdot_route_segment
FROM model_network m
LEFT JOIN conflation.njdot_best_match nj ON m.gid = nj.model_id
LEFT JOIN conflation.penndot_best_match pa ON m.gid = pa.model_id;

-- ============================================================================
-- OUTPUT SCHEMA
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS output;

-- Final production table - all model network fields + speed data with match quality metrics
DROP TABLE IF EXISTS output.model_network_with_speed CASCADE;
CREATE TABLE output.model_network_with_speed AS
SELECT
  a.*,
  b.speed_mph as posted_speed,
  b.source as speed_source,
  b.source_id,
  b.matched_pts,
  b.total_pts,
  b.pct_match,
  b.avg_distance_m as speed_match_distance,
  b.njdot_sri,
  b.njdot_route_segment
FROM model_network a
LEFT JOIN conflation.model_with_speed b
  ON a.gid = b.model_id;

-- Create spatial index
CREATE INDEX model_network_with_speed_geom_idx ON output.model_network_with_speed USING GIST (geom);

-- Summary statistics
SELECT 'Speed Data Conflation Summary' as summary;

SELECT
  COALESCE(speed_source, 'no_match') as speed_source,
  COUNT(*) as segment_count,
  ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) as percentage,
  ROUND(AVG(posted_speed)::numeric, 1) as avg_speed_mph,
  ROUND(AVG(pct_match)::numeric, 1) as avg_pct_match,
  ROUND(AVG(speed_match_distance)::numeric, 1) as avg_distance_m
FROM output.model_network_with_speed
GROUP BY speed_source
ORDER BY
  CASE speed_source
    WHEN 'njdot' THEN 1
    WHEN 'penndot' THEN 2
    WHEN 'no_match' THEN 3
  END;

-- Match quality distribution
SELECT 'Match Quality Distribution (by % overlap)' as summary;

SELECT
  speed_source,
  CASE
    WHEN pct_match >= 80 THEN '80-100% (excellent)'
    WHEN pct_match >= 50 THEN '50-79% (good)'
    WHEN pct_match >= 25 THEN '25-49% (fair)'
    ELSE '0-24% (poor)'
  END as match_quality,
  COUNT(*) as segment_count
FROM output.model_network_with_speed
WHERE speed_source IS NOT NULL
GROUP BY speed_source,
  CASE
    WHEN pct_match >= 80 THEN '80-100% (excellent)'
    WHEN pct_match >= 50 THEN '50-79% (good)'
    WHEN pct_match >= 25 THEN '25-49% (fair)'
    ELSE '0-24% (poor)'
  END
ORDER BY speed_source,
  CASE
    WHEN pct_match >= 80 THEN 1
    WHEN pct_match >= 50 THEN 2
    WHEN pct_match >= 25 THEN 3
    ELSE 4
  END;
