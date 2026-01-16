-- Convert NJDOT speed data (SRI + milepost) to line geometries using M values
-- This creates a materialized view of speed data as spatial features for verification

-- ============================================================================
-- NJDOT SPEED DATA TO GEOMETRY
-- ============================================================================

DROP MATERIALIZED VIEW IF EXISTS njdot_speed_geometries CASCADE;
CREATE MATERIALIZED VIEW njdot_speed_geometries AS
WITH speed_with_geometry AS (
  -- Primary direction: Direct M value mapping
  SELECT
    s."SRI" as sri,
    s."Start Milepost" as start_mp,
    s."End Milepost" as end_mp,
    s."Route Segment" as route_segment,
    s."Posted Speed Limit" as speed_limit,
    r.sri as road_sri,
    r.direction,
    -- Extract the portion of the line between start and end mileposts using M values
    ST_LineSubstring(
      r.geom,
      -- Convert milepost to fraction of line length
      LEAST(GREATEST(
        (s."Start Milepost" - ST_M(ST_StartPoint(r.geom))) /
        NULLIF(ST_M(ST_EndPoint(r.geom)) - ST_M(ST_StartPoint(r.geom)), 0),
        0), 1),
      LEAST(GREATEST(
        (s."End Milepost" - ST_M(ST_StartPoint(r.geom))) /
        NULLIF(ST_M(ST_EndPoint(r.geom)) - ST_M(ST_StartPoint(r.geom)), 0),
        0), 1)
    ) as geom
  FROM njdot_speed s
  JOIN njdot_roads r ON s."SRI" = r.sri
  WHERE s."Route Segment" IN ('Primary', 'Express')
    AND s."Posted Speed Limit" IS NOT NULL
    AND s."Posted Speed Limit" > 0
    AND s."Posted Speed Limit" <> 99
    -- Check that mileposts fall within the road's M value range (with 0.01 mile tolerance)
    AND s."Start Milepost" <= ST_M(ST_EndPoint(r.geom)) + 0.01
    AND s."End Milepost" >= ST_M(ST_StartPoint(r.geom)) - 0.01

  UNION ALL

  -- Secondary direction: Map to actual secondary road segments (child segments)
  -- Speed milepost references parent road M values in reverse
  SELECT
    s."SRI" as sri,
    s."Start Milepost" as start_mp,
    s."End Milepost" as end_mp,
    s."Route Segment" as route_segment,
    s."Posted Speed Limit" as speed_limit,
    r.sri as road_sri,
    r.direction,
    -- Extract portion of child geometry that overlaps with speed range
    -- Speed mileposts map to parent M: parent.parent_mp_ - speed_milepost
    -- Child segment spans parent M: parent_mp1 to parent_mp_
    ST_LineSubstring(
      r.geom,
      -- Start fraction: where speed range starts within child segment
      LEAST(GREATEST(
        (GREATEST(
          LEAST(r.parent_mp_, r.parent_mp1),
          parent.parent_mp_ - s."End Milepost"
        ) - LEAST(r.parent_mp_, r.parent_mp1)) /
        NULLIF(ABS(r.parent_mp_ - r.parent_mp1), 0),
        0), 1),
      -- End fraction: where speed range ends within child segment
      LEAST(GREATEST(
        (LEAST(
          GREATEST(r.parent_mp_, r.parent_mp1),
          parent.parent_mp_ - s."Start Milepost"
        ) - LEAST(r.parent_mp_, r.parent_mp1)) /
        NULLIF(ABS(r.parent_mp_ - r.parent_mp1), 0),
        0), 1)
    ) as geom
  FROM njdot_speed s
  -- Join to parent road first to get parent_mp_ for reverse calculation
  JOIN njdot_roads parent ON s."SRI" = parent.sri AND parent.sri = parent.parent_sri
  -- Then join to all child segments that reference this parent
  JOIN njdot_roads r ON r.parent_sri = s."SRI" AND r.sri != r.parent_sri
  WHERE s."Route Segment" IN ('Secondary', 'Express Secondary')
    AND s."Posted Speed Limit" IS NOT NULL
    AND s."Posted Speed Limit" > 0
    AND s."Posted Speed Limit" <> 99
    -- Check if child segment's parent mileposts overlap with speed range
    -- Speed range in parent M values: (parent_mp_ - end) to (parent_mp_ - start)
    -- Child segment covers: parent_mp1 to parent_mp_ (note: may be reversed)
    AND (
      -- Child segment overlaps with speed range
      (LEAST(r.parent_mp_, r.parent_mp1) <= (parent.parent_mp_ - s."Start Milepost") + 0.01)
      AND
      (GREATEST(r.parent_mp_, r.parent_mp1) >= (parent.parent_mp_ - s."End Milepost") - 0.01)
    )
)
SELECT
  row_number() OVER () as gid,
  sri,
  start_mp,
  end_mp,
  route_segment,
  speed_limit,
  road_sri,
  direction,
  -- Strip M dimension for simpler geometry
  ST_Force2D(geom)::geometry(LineString, 4326) as geom
FROM speed_with_geometry
WHERE geom IS NOT NULL
  AND ST_Length(geom) > 0;

-- Create spatial index
CREATE INDEX njdot_speed_geometries_geom_idx ON njdot_speed_geometries USING GIST (geom);

-- Create indexes for querying
CREATE INDEX njdot_speed_geometries_sri_idx ON njdot_speed_geometries (sri);
CREATE INDEX njdot_speed_geometries_speed_idx ON njdot_speed_geometries (speed_limit);

-- Summary statistics
SELECT 'NJDOT Speed Geometries Created' as summary;

SELECT
  route_segment,
  COUNT(*) as segment_count,
  ROUND(AVG(speed_limit)::numeric, 1) as avg_speed,
  MIN(speed_limit) as min_speed,
  MAX(speed_limit) as max_speed,
  ROUND((SUM(ST_Length(geom::geography)) / 1000)::numeric, 1) as total_km
FROM njdot_speed_geometries
GROUP BY route_segment
ORDER BY route_segment;
