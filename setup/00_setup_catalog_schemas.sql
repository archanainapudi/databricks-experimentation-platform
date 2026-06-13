-- =====================================================================
-- 00_setup_catalog_schemas.sql
--
-- One-time setup for the continuous experimentation platform prototype.
-- Run this in a Databricks SQL editor / notebook (%sql) using a
-- principal that has CREATE CATALOG (or CREATE SCHEMA on an existing
-- catalog) privileges on the Unity Catalog metastore.
--
-- Default layout (everything in one catalog, one schema per medallion
-- layer):
--   experimentation_platform.raw     -> landing volume for "raw S3" files
--   experimentation_platform.bronze  -> Auto Loader ingested tables
--   experimentation_platform.silver  -> cleaned / deduped tables
--   experimentation_platform.gold    -> funnel & experiment tables for BI
--
-- If your org already has a catalog convention, change CATALOG_NAME
-- below (and in every other script / notebook) and skip the
-- CREATE CATALOG statement (use the existing catalog instead).
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. Catalog
-- ---------------------------------------------------------------------
CREATE CATALOG IF NOT EXISTS experimentation_platform
  COMMENT 'Prototype: continuous experimentation platform for consumer app (funnels + A/B tests)';

USE CATALOG experimentation_platform;

-- ---------------------------------------------------------------------
-- 2. Schemas (one per medallion layer)
-- ---------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS raw
  COMMENT 'Landing zone metadata + managed volume that simulates the raw S3 event/experiment bucket';

CREATE SCHEMA IF NOT EXISTS bronze
  COMMENT 'Raw ingested tables, 1:1 with landing files (Auto Loader streaming tables)';

CREATE SCHEMA IF NOT EXISTS silver
  COMMENT 'Cleaned, deduplicated, validated tables';

CREATE SCHEMA IF NOT EXISTS gold
  COMMENT 'Business-level funnel & experiment tables consumed by the PM dashboard';

-- ---------------------------------------------------------------------
-- 3. Landing volume
--
-- Option A (default, simplest for a prototype): managed volume backed
-- by the metastore's default storage. The data generator notebook
-- writes JSON files here and Auto Loader reads from here.
-- ---------------------------------------------------------------------
CREATE VOLUME IF NOT EXISTS experimentation_platform.raw.landing
  COMMENT 'Landing zone for synthetic events / experiment assignments / users - stands in for the raw S3 object store';

-- ---------------------------------------------------------------------
-- Option B (closer to production): point the volume at a real S3
-- location you control. Requires a Storage Credential (IAM role with
-- s3:GetObject/PutObject/ListBucket on the bucket) and an External
-- Location to already exist - see README.md "AWS / Unity Catalog
-- prerequisites" section. Uncomment and adjust if you want raw events
-- to truly land in S3 rather than a UC-managed volume.
-- ---------------------------------------------------------------------
-- CREATE EXTERNAL LOCATION IF NOT EXISTS experimentation_platform_raw_loc
--   URL 's3://YOUR-BUCKET/experimentation-platform/raw'
--   WITH (STORAGE CREDENTIAL your_storage_credential)
--   COMMENT 'Raw landing zone for experimentation platform event data';
--
-- CREATE VOLUME IF NOT EXISTS experimentation_platform.raw.landing
--   LOCATION 's3://YOUR-BUCKET/experimentation-platform/raw'
--   COMMENT 'Landing zone for synthetic events / experiment assignments / users (external S3)';

-- ---------------------------------------------------------------------
-- 4. Sanity check
-- ---------------------------------------------------------------------
SHOW SCHEMAS IN experimentation_platform;
LIST '/Volumes/experimentation_platform/raw/landing';
