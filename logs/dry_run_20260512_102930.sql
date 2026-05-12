
################################################################################
#  DRY RUN — 15 steps  |  bundle_id=com.grofers.customerapp
#  train: 20260421 -> 20260425  |  val: 20260427 -> 20260428
################################################################################


================================================================================
-- STEP [1]  CREATE DATABASE
================================================================================

-- Statement 1/1:
CREATE DATABASE IF NOT EXISTS aayushi;;

================================================================================
-- STEP [2]  CREATE ORGANIC TABLE
================================================================================

-- Statement 1/3:
DROP TABLE IF EXISTS aayushi.organic;

-- Statement 2/3:
CREATE EXTERNAL TABLE aayushi.organic (
    timestamp        BIGINT,
    bundle_id        STRING,
    category         STRING,
    device_maker     STRING,
    device_model     STRING,
    os_version       STRING,
    city             STRING,
    event_type       STRING,
    device_id        STRING,
    carrier          STRING,
    connection_type  STRING
)
PARTITIONED BY (event_date STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '|'
STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/'
TBLPROPERTIES ('compression.type'='gzip');

-- Statement 3/3:
-- ================================================================================
-- [2a] ADD ORGANIC PARTITIONS
-- ================================================================================
ALTER TABLE aayushi.organic ADD IF NOT EXISTS
PARTITION (event_date='20260415') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260415/'
PARTITION (event_date='20260416') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260416/'
PARTITION (event_date='20260417') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260417/'
PARTITION (event_date='20260418') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260418/'
PARTITION (event_date='20260419') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260419/'
PARTITION (event_date='20260420') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260420/'
PARTITION (event_date='20260421') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260421/'
PARTITION (event_date='20260422') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260422/'
PARTITION (event_date='20260423') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260423/'
PARTITION (event_date='20260424') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260424/'
PARTITION (event_date='20260425') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260425/'
PARTITION (event_date='20260426') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260426/'
PARTITION (event_date='20260427') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260427/'
PARTITION (event_date='20260428') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260428/'
PARTITION (event_date='20260429') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260429/'
PARTITION (event_date='20260430') LOCATION 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/organic/20260430/';;

================================================================================
-- STEP [2.5]  BUILD CITY â†’ PINCODE BRIDGE
================================================================================

-- Statement 1/2:
DROP TABLE IF EXISTS aayushi.city_pincode_map;

-- Statement 2/2:
CREATE TABLE aayushi.city_pincode_map
WITH (
    format = 'PARQUET',
    external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/city_pincode_map/'
) AS
WITH city_pincode_counts AS (
    SELECT
        TRIM(LOWER(city))  AS city,
        postal_code,
        COUNT(*)           AS cnt
    FROM mobavenue_dsp.rtb_bids
    WHERE year = 2026 AND month = 4 AND day IN (21, 22, 23)
      AND city        IS NOT NULL AND city        NOT IN ('', 'null')
      AND postal_code IS NOT NULL AND postal_code NOT IN ('', 'null')
      AND country_code = 'IND'
    GROUP BY TRIM(LOWER(city)), postal_code
),
ranked AS (
    SELECT
        city,
        postal_code,
        ROW_NUMBER() OVER (
            PARTITION BY city
            ORDER BY cnt DESC
        ) AS rn
    FROM city_pincode_counts
)
SELECT city, postal_code
FROM ranked
WHERE rn = 1;;

================================================================================
-- STEP [3]  FILTER ORGANIC DATA
================================================================================

-- Statement 1/2:
DROP TABLE IF EXISTS aayushi.organic_filtered;

-- Statement 2/2:
CREATE TABLE aayushi.organic_filtered
WITH (
    format = 'PARQUET',
    parquet_compression = 'SNAPPY',
    external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/organic_filtered/'
) AS
SELECT DISTINCT
    timestamp,
    TRIM(LOWER(o.device_id))       AS device_id,
    TRIM(LOWER(o.bundle_id))       AS bundle_id,
    TRIM(LOWER(o.category))        AS category,
    TRIM(LOWER(o.device_maker))    AS device_maker,
    TRIM(LOWER(o.device_model))    AS device_model,
    TRIM(LOWER(o.os_version))      AS os_version,
    TRIM(LOWER(o.city))            AS city,
    TRIM(LOWER(o.event_type))      AS event_type,
    TRIM(LOWER(o.carrier))         AS carrier,
    TRIM(LOWER(o.connection_type)) AS connection_type,
    o.event_date
FROM aayushi.organic o
INNER JOIN (
    SELECT DISTINCT TRIM(LOWER(device_id)) AS device_id
    FROM mobavenue_dsp.rtb_bids
    WHERE year = 2026 AND month = 4 AND day IN (21, 22, 23, 24, 25)
      AND device_id IS NOT NULL AND device_id NOT IN ('', 'null')
) b ON TRIM(LOWER(o.device_id)) = b.device_id
WHERE o.bundle_id = 'com.grofers.customerapp'
  AND o.event_type IN ('install','INSTALL')
  AND o.device_id IS NOT NULL AND o.device_id NOT IN ('', 'null','00000000-0000-0000-0000-000000000000')
  AND o.bundle_id IS NOT NULL AND o.bundle_id NOT IN ('', 'null')
  AND o.carrier IS NOT NULL
  AND o.category IS NOT NULL AND o.category NOT IN ('', 'null');;

================================================================================
-- STEP [4]  CREATE LOOKUP TABLES
================================================================================

-- Statement 1/4:
DROP TABLE IF EXISTS aayushi.top_makers_models;

-- Statement 2/4:
CREATE TABLE aayushi.top_makers_models
WITH (
    format = 'PARQUET',
    external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/top_makers_models/'
) AS
WITH base AS (
    SELECT
        TRIM(LOWER(device_maker)) AS device_maker,
        TRIM(LOWER(device_model)) AS device_model
    FROM aayushi.organic_filtered
    WHERE device_maker IS NOT NULL AND device_maker NOT IN ('', 'null')
      AND device_model IS NOT NULL AND device_model NOT IN ('', 'null')
),
ranked_models AS (
    SELECT
        device_maker,
        device_model,
        ROW_NUMBER() OVER (PARTITION BY device_maker ORDER BY COUNT(*) DESC) AS model_rank
    FROM base
    GROUP BY device_maker, device_model
)
SELECT device_maker, device_model
FROM ranked_models
WHERE model_rank <= 1000;

-- Statement 3/4:
DROP TABLE IF EXISTS aayushi.top_carriers;

-- Statement 4/4:
CREATE TABLE aayushi.top_carriers
WITH (
    format = 'PARQUET',
    external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/top_carriers/'
) AS
SELECT TRIM(LOWER(carrier)) AS carrier
FROM aayushi.organic_filtered
WHERE carrier IS NOT NULL AND carrier NOT IN ('', 'null')
GROUP BY TRIM(LOWER(carrier))
ORDER BY COUNT(*) DESC
LIMIT 7;;

================================================================================
-- STEP [5]  CLEAN ORGANIC TRAINING
================================================================================

-- Statement 1/2:
DROP TABLE IF EXISTS aayushi.organic_clean_train;

-- Statement 2/2:
CREATE TABLE aayushi.organic_clean_train
WITH (
    format = 'PARQUET',
    parquet_compression = 'SNAPPY',
    external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/organic_clean_train/'
) AS
SELECT DISTINCT
    TRIM(LOWER(o.device_id))                                                  AS dev_id,
    COALESCE(mm.device_maker, 'U')                                            AS dev_mk,
    COALESCE(mm.device_model, 'U')                                            AS dev_md,
    COALESCE(tc.carrier,      'U')                                            AS car,
    TRIM(LOWER(SPLIT_PART(o.os_version, '.', 1)))                             AS os_v,
    COALESCE(TRIM(LOWER(o.connection_type)), 'U')                             AS con_t,
    COALESCE(TRIM(LOWER(pd.major_city)),          'U')                        AS city,
    COALESCE(TRIM(LOWER(pd.state_original)),       'U')                       AS state,
    COALESCE(TRIM(LOWER(pd.city_tier)),            'U')                       AS c_tier,
    COALESCE(TRIM(LOWER(pd.region)),               'U')                       AS geo_r,
    COALESCE(TRIM(LOWER(pd.income_bucket)),        'U')                       AS inc_b,
    COALESCE(TRIM(LOWER(pd.district_population)),  'U')                       AS dist_pop,
    COALESCE(CAST(pd.is_metro_city              AS VARCHAR), 'false')         AS metro,
    COALESCE(CAST(pd.is_state_capital           AS VARCHAR), 'false')         AS cap,
    COALESCE(CAST(pd.is_coastal                 AS VARCHAR), 'false')         AS coast,
    COALESCE(CAST(pd.is_smart_city              AS VARCHAR), 'false')         AS smart,
    COALESCE(CAST(pd.is_union_territory_capital AS VARCHAR), 'false')         AS ut_cap,
    COALESCE(CAST(pd.coastal_city               AS VARCHAR), 'false')         AS coast_c,
    COALESCE(CAST(pd.has_airport                AS VARCHAR), 'false')         AS airp,
    COALESCE(CAST(pd.has_international_airport  AS VARCHAR), 'false')         AS intl_airp,
    COALESCE(CAST(pd.has_metro_rail             AS VARCHAR), 'false')         AS metro_r,
    COALESCE(CAST(pd.has_seaport                AS VARCHAR), 'false')         AS seap,
    COALESCE(CAST(pd.major_railway_station      AS VARCHAR), 'false')         AS rail,
    COALESCE(CAST(pd.is_it_hub                  AS VARCHAR), 'false')         AS it_hub,
    COALESCE(CAST(pd.is_manufacturing_hub       AS VARCHAR), 'false')         AS mfg_hub,
    COALESCE(CAST(pd.is_financial_center        AS VARCHAR), 'false')         AS fin_hub,
    COALESCE(CAST(pd.is_textile_hub             AS VARCHAR), 'false')         AS tex_hub,
    COALESCE(CAST(pd.is_education_hub           AS VARCHAR), 'false')         AS edu_hub,
    COALESCE(CAST(pd.is_tourist_city            AS VARCHAR), 'false')         AS tour,
    COALESCE(TRY_CAST(pd.latitude                     AS DOUBLE), 0.0)        AS lat,
    COALESCE(TRY_CAST(pd.longitude                    AS DOUBLE), 0.0)        AS lon,
    COALESCE(TRY_CAST(pd.distance_to_state_capital    AS DOUBLE), 0.0)        AS dist_cap,
    COALESCE(TRY_CAST(pd.literacy_rate                AS DOUBLE), 0.0)        AS lit_r,
    COALESCE(TRY_CAST(pd.median_age_estimate          AS DOUBLE), 0.0)        AS med_age,
    COALESCE(TRY_CAST(pd.consumer_price_index         AS DOUBLE), 0.0)        AS cpi,
    COALESCE(TRY_CAST(pd.digital_payment_index        AS DOUBLE), 0.0)        AS dpi,
    COALESCE(TRY_CAST(pd.internet_penetration_state   AS DOUBLE), 0.0)        AS inet_p,
    COALESCE(TRY_CAST(pd.smartphone_penetration_state AS DOUBLE), 0.0)        AS smp_p,
    COALESCE(TRY_CAST(pd.district_population_numeric  AS BIGINT),  0)         AS dist_pop_n,
    COALESCE(TRY_CAST(pd.sex_ratio                    AS DOUBLE), 0.0)        AS sex_r,
    COALESCE(TRY_CAST(ds.months_since_launch AS INT), 0)                      AS msl,
    COALESCE(ds.price_inr, 'U')                                               AS pr_inr,
    COALESCE(TRY_CAST(ds.ram_gb     AS DOUBLE), 0.0)                          AS ram,
    COALESCE(TRY_CAST(ds.storage_gb AS DOUBLE), 0.0)                          AS stor,
    CASE
        WHEN mp.first_seen_date IS NULL THEN 'r1'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-21') < 5           THEN 'r1'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-21') BETWEEN 5  AND 14 THEN 'r2'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-21') BETWEEN 15 AND 24 THEN 'r3'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-21') BETWEEN 25 AND 44 THEN 'r4'
        ELSE 'r5'
    END AS rec
FROM aayushi.organic_filtered o
INNER JOIN aayushi.city_pincode_map cpm
    ON TRIM(LOWER(o.city)) = cpm.city
INNER JOIN imp_tables.pincode_data pd
    ON cpm.postal_code = pd.pincode
LEFT JOIN aayushi.top_makers_models mm
    ON TRIM(LOWER(o.device_maker)) = mm.device_maker
   AND TRIM(LOWER(o.device_model)) = mm.device_model
LEFT JOIN aayushi.top_carriers tc
    ON TRIM(LOWER(o.carrier)) = tc.carrier
LEFT JOIN imp_tables.device_specs_iceberg ds
    ON TRIM(LOWER(o.device_maker)) = TRIM(LOWER(ds.device_manufacturer))
   AND TRIM(LOWER(o.device_model)) = TRIM(LOWER(ds.device_model))
INNER JOIN master_profiles_grofers.global_device_profiles mp
    ON TRIM(LOWER(o.device_id)) = mp.device_id
WHERE o.event_date BETWEEN '20260421' AND '20260425'
  AND o.bundle_id  = 'com.grofers.customerapp'
  AND o.device_id  IS NOT NULL AND o.device_id  NOT IN ('', 'null')
  AND o.category   IS NOT NULL AND o.category   NOT IN ('', 'null')
  AND o.city       IS NOT NULL AND o.city       NOT IN ('', 'null')
  AND o.os_version IS NOT NULL AND o.os_version NOT IN ('', 'null');;

================================================================================
-- STEP [6]  CLEAN ORGANIC VALIDATION
================================================================================

-- Statement 1/2:
DROP TABLE IF EXISTS aayushi.organic_clean_val;

-- Statement 2/2:
CREATE TABLE aayushi.organic_clean_val
WITH (
    format = 'PARQUET',
    parquet_compression = 'SNAPPY',
    external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/organic_clean_val/'
) AS
SELECT DISTINCT
    TRIM(LOWER(o.device_id))                                                  AS dev_id,
    COALESCE(mm.device_maker, 'U')                                            AS dev_mk,
    COALESCE(mm.device_model, 'U')                                            AS dev_md,
    COALESCE(tc.carrier,      'U')                                            AS car,
    TRIM(LOWER(SPLIT_PART(o.os_version, '.', 1)))                             AS os_v,
    COALESCE(TRIM(LOWER(o.connection_type)), 'U')                             AS con_t,
    COALESCE(TRIM(LOWER(pd.major_city)),          'U')                        AS city,
    COALESCE(TRIM(LOWER(pd.state_original)),       'U')                       AS state,
    COALESCE(TRIM(LOWER(pd.city_tier)),            'U')                       AS c_tier,
    COALESCE(TRIM(LOWER(pd.region)),               'U')                       AS geo_r,
    COALESCE(TRIM(LOWER(pd.income_bucket)),        'U')                       AS inc_b,
    COALESCE(TRIM(LOWER(pd.district_population)),  'U')                       AS dist_pop,
    COALESCE(CAST(pd.is_metro_city              AS VARCHAR), 'false')         AS metro,
    COALESCE(CAST(pd.is_state_capital           AS VARCHAR), 'false')         AS cap,
    COALESCE(CAST(pd.is_coastal                 AS VARCHAR), 'false')         AS coast,
    COALESCE(CAST(pd.is_smart_city              AS VARCHAR), 'false')         AS smart,
    COALESCE(CAST(pd.is_union_territory_capital AS VARCHAR), 'false')         AS ut_cap,
    COALESCE(CAST(pd.coastal_city               AS VARCHAR), 'false')         AS coast_c,
    COALESCE(CAST(pd.has_airport                AS VARCHAR), 'false')         AS airp,
    COALESCE(CAST(pd.has_international_airport  AS VARCHAR), 'false')         AS intl_airp,
    COALESCE(CAST(pd.has_metro_rail             AS VARCHAR), 'false')         AS metro_r,
    COALESCE(CAST(pd.has_seaport                AS VARCHAR), 'false')         AS seap,
    COALESCE(CAST(pd.major_railway_station      AS VARCHAR), 'false')         AS rail,
    COALESCE(CAST(pd.is_it_hub                  AS VARCHAR), 'false')         AS it_hub,
    COALESCE(CAST(pd.is_manufacturing_hub       AS VARCHAR), 'false')         AS mfg_hub,
    COALESCE(CAST(pd.is_financial_center        AS VARCHAR), 'false')         AS fin_hub,
    COALESCE(CAST(pd.is_textile_hub             AS VARCHAR), 'false')         AS tex_hub,
    COALESCE(CAST(pd.is_education_hub           AS VARCHAR), 'false')         AS edu_hub,
    COALESCE(CAST(pd.is_tourist_city            AS VARCHAR), 'false')         AS tour,
    COALESCE(TRY_CAST(pd.latitude                     AS DOUBLE), 0.0)        AS lat,
    COALESCE(TRY_CAST(pd.longitude                    AS DOUBLE), 0.0)        AS lon,
    COALESCE(TRY_CAST(pd.distance_to_state_capital    AS DOUBLE), 0.0)        AS dist_cap,
    COALESCE(TRY_CAST(pd.literacy_rate                AS DOUBLE), 0.0)        AS lit_r,
    COALESCE(TRY_CAST(pd.median_age_estimate          AS DOUBLE), 0.0)        AS med_age,
    COALESCE(TRY_CAST(pd.consumer_price_index         AS DOUBLE), 0.0)        AS cpi,
    COALESCE(TRY_CAST(pd.digital_payment_index        AS DOUBLE), 0.0)        AS dpi,
    COALESCE(TRY_CAST(pd.internet_penetration_state   AS DOUBLE), 0.0)        AS inet_p,
    COALESCE(TRY_CAST(pd.smartphone_penetration_state AS DOUBLE), 0.0)        AS smp_p,
    COALESCE(TRY_CAST(pd.district_population_numeric  AS BIGINT),  0)         AS dist_pop_n,
    COALESCE(TRY_CAST(pd.sex_ratio                    AS DOUBLE), 0.0)        AS sex_r,
    COALESCE(TRY_CAST(ds.months_since_launch AS INT), 0)                      AS msl,
    COALESCE(ds.price_inr, 'U')                                               AS pr_inr,
    COALESCE(TRY_CAST(ds.ram_gb     AS DOUBLE), 0.0)                          AS ram,
    COALESCE(TRY_CAST(ds.storage_gb AS DOUBLE), 0.0)                          AS stor,
    CASE
        WHEN mp.first_seen_date IS NULL THEN 'r1'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-27') < 5           THEN 'r1'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-27') BETWEEN 5  AND 14 THEN 'r2'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-27') BETWEEN 15 AND 24 THEN 'r3'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-27') BETWEEN 25 AND 44 THEN 'r4'
        ELSE 'r5'
    END AS rec
FROM aayushi.organic_filtered o
INNER JOIN aayushi.city_pincode_map cpm
    ON TRIM(LOWER(o.city)) = cpm.city
INNER JOIN imp_tables.pincode_data pd
    ON cpm.postal_code = pd.pincode
LEFT JOIN aayushi.top_makers_models mm
    ON TRIM(LOWER(o.device_maker)) = mm.device_maker
   AND TRIM(LOWER(o.device_model)) = mm.device_model
LEFT JOIN aayushi.top_carriers tc
    ON TRIM(LOWER(o.carrier)) = tc.carrier
LEFT JOIN imp_tables.device_specs_iceberg ds
    ON TRIM(LOWER(o.device_maker)) = TRIM(LOWER(ds.device_manufacturer))
   AND TRIM(LOWER(o.device_model)) = TRIM(LOWER(ds.device_model))
INNER JOIN master_profiles_grofers.global_device_profiles mp
    ON TRIM(LOWER(o.device_id)) = mp.device_id
WHERE o.event_date BETWEEN '20260427' AND '20260428'
  AND o.bundle_id  = 'com.grofers.customerapp'
  AND o.device_id  IS NOT NULL AND o.device_id  NOT IN ('', 'null')
  AND o.category   IS NOT NULL AND o.category   NOT IN ('', 'null')
  AND o.city       IS NOT NULL AND o.city       NOT IN ('', 'null')
  AND o.os_version IS NOT NULL AND o.os_version NOT IN ('', 'null');;

================================================================================
-- STEP [7]  CREATE POSITIVE DEVICE LISTS
================================================================================

-- Statement 1/6:
DROP TABLE IF EXISTS aayushi.train_pos_devices;

-- Statement 2/6:
CREATE TABLE aayushi.train_pos_devices
WITH (format = 'PARQUET', external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/train_pos_devices/')
AS SELECT DISTINCT dev_id FROM aayushi.organic_clean_train;

-- Statement 3/6:
DROP TABLE IF EXISTS aayushi.val_pos_devices;

-- Statement 4/6:
CREATE TABLE aayushi.val_pos_devices
WITH (format = 'PARQUET', external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/val_pos_devices/')
AS SELECT DISTINCT dev_id FROM aayushi.organic_clean_val;

-- Statement 5/6:
DROP TABLE IF EXISTS aayushi.test_pos_devices;

-- Statement 6/6:
CREATE TABLE aayushi.test_pos_devices
WITH (format = 'PARQUET', external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/test_pos_devices/')
AS SELECT DISTINCT TRIM(LOWER(device_id)) AS dev_id
   FROM aayushi.organic_filtered
   WHERE device_id IS NOT NULL AND device_id NOT IN ('', 'null');;

================================================================================
-- STEP [8]  CLEAN TRAINING BIDS
================================================================================

-- Statement 1/2:
DROP TABLE IF EXISTS aayushi.bids_clean_train;

-- Statement 2/2:
CREATE TABLE aayushi.bids_clean_train
WITH (
    format = 'PARQUET',
    parquet_compression = 'SNAPPY',
    external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/bids_clean_train/'
) AS
SELECT DISTINCT
    TRIM(LOWER(b.device_id))                                                  AS dev_id,
    COALESCE(mm.device_maker, 'U')                                            AS dev_mk,
    COALESCE(mm.device_model, 'U')                                            AS dev_md,
    COALESCE(tc.carrier,      'U')                                            AS car,
    TRIM(LOWER(SPLIT_PART(b.device_osv, '.', 1)))                             AS os_v,
    TRIM(LOWER(b.connection_type))                                            AS con_t,
    COALESCE(TRIM(LOWER(pd.major_city)),          'U')                        AS city,
    COALESCE(TRIM(LOWER(pd.state_original)),       'U')                       AS state,
    COALESCE(TRIM(LOWER(pd.city_tier)),            'U')                       AS c_tier,
    COALESCE(TRIM(LOWER(pd.region)),               'U')                       AS geo_r,
    COALESCE(TRIM(LOWER(pd.income_bucket)),        'U')                       AS inc_b,
    COALESCE(TRIM(LOWER(pd.district_population)),  'U')                       AS dist_pop,
    COALESCE(CAST(pd.is_metro_city              AS VARCHAR), 'false')         AS metro,
    COALESCE(CAST(pd.is_state_capital           AS VARCHAR), 'false')         AS cap,
    COALESCE(CAST(pd.is_coastal                 AS VARCHAR), 'false')         AS coast,
    COALESCE(CAST(pd.is_smart_city              AS VARCHAR), 'false')         AS smart,
    COALESCE(CAST(pd.is_union_territory_capital AS VARCHAR), 'false')         AS ut_cap,
    COALESCE(CAST(pd.coastal_city               AS VARCHAR), 'false')         AS coast_c,
    COALESCE(CAST(pd.has_airport                AS VARCHAR), 'false')         AS airp,
    COALESCE(CAST(pd.has_international_airport  AS VARCHAR), 'false')         AS intl_airp,
    COALESCE(CAST(pd.has_metro_rail             AS VARCHAR), 'false')         AS metro_r,
    COALESCE(CAST(pd.has_seaport                AS VARCHAR), 'false')         AS seap,
    COALESCE(CAST(pd.major_railway_station      AS VARCHAR), 'false')         AS rail,
    COALESCE(CAST(pd.is_it_hub                  AS VARCHAR), 'false')         AS it_hub,
    COALESCE(CAST(pd.is_manufacturing_hub       AS VARCHAR), 'false')         AS mfg_hub,
    COALESCE(CAST(pd.is_financial_center        AS VARCHAR), 'false')         AS fin_hub,
    COALESCE(CAST(pd.is_textile_hub             AS VARCHAR), 'false')         AS tex_hub,
    COALESCE(CAST(pd.is_education_hub           AS VARCHAR), 'false')         AS edu_hub,
    COALESCE(CAST(pd.is_tourist_city            AS VARCHAR), 'false')         AS tour,
    COALESCE(TRY_CAST(pd.latitude                     AS DOUBLE), 0.0)        AS lat,
    COALESCE(TRY_CAST(pd.longitude                    AS DOUBLE), 0.0)        AS lon,
    COALESCE(TRY_CAST(pd.distance_to_state_capital    AS DOUBLE), 0.0)        AS dist_cap,
    COALESCE(TRY_CAST(pd.literacy_rate                AS DOUBLE), 0.0)        AS lit_r,
    COALESCE(TRY_CAST(pd.median_age_estimate          AS DOUBLE), 0.0)        AS med_age,
    COALESCE(TRY_CAST(pd.consumer_price_index         AS DOUBLE), 0.0)        AS cpi,
    COALESCE(TRY_CAST(pd.digital_payment_index        AS DOUBLE), 0.0)        AS dpi,
    COALESCE(TRY_CAST(pd.internet_penetration_state   AS DOUBLE), 0.0)        AS inet_p,
    COALESCE(TRY_CAST(pd.smartphone_penetration_state AS DOUBLE), 0.0)        AS smp_p,
    COALESCE(TRY_CAST(pd.district_population_numeric  AS BIGINT),  0)         AS dist_pop_n,
    COALESCE(TRY_CAST(pd.sex_ratio                    AS DOUBLE), 0.0)        AS sex_r,
    COALESCE(TRY_CAST(ds.months_since_launch AS INT), 0)                      AS msl,
    COALESCE(ds.price_inr, 'U')                                               AS pr_inr,
    COALESCE(TRY_CAST(ds.ram_gb     AS DOUBLE), 0.0)                          AS ram,
    COALESCE(TRY_CAST(ds.storage_gb AS DOUBLE), 0.0)                          AS stor,
    CASE
        WHEN mp.first_seen_date IS NULL THEN 'r1'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-21') < 5           THEN 'r1'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-21') BETWEEN 5  AND 14 THEN 'r2'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-21') BETWEEN 15 AND 24 THEN 'r3'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-21') BETWEEN 25 AND 44 THEN 'r4'
        ELSE 'r5'
    END AS rec
FROM mobavenue_dsp.rtb_bids b
INNER JOIN imp_tables.pincode_data pd
    ON b.postal_code = pd.pincode
LEFT JOIN aayushi.top_makers_models mm
    ON TRIM(LOWER(b.device_manufacturer)) = mm.device_maker
   AND TRIM(LOWER(b.device_model))        = mm.device_model
LEFT JOIN aayushi.top_carriers tc
    ON TRIM(LOWER(b.carrier)) = tc.carrier
LEFT JOIN imp_tables.device_specs_iceberg ds
    ON TRIM(LOWER(b.device_manufacturer)) = TRIM(LOWER(ds.device_manufacturer))
   AND TRIM(LOWER(b.device_model))        = TRIM(LOWER(ds.device_model))
INNER JOIN master_profiles_grofers.global_device_profiles mp
    ON TRIM(LOWER(b.device_id)) = mp.device_id
WHERE b.year = 2026 AND b.month = 4 AND b.day IN (21, 22, 23, 24, 25)
  AND b.device_id           IS NOT NULL AND b.device_id           NOT IN ('', 'null')
  AND b.device_model        IS NOT NULL AND b.device_model        NOT IN ('', 'null')
  AND b.device_manufacturer IS NOT NULL AND b.device_manufacturer NOT IN ('', 'null')
  AND b.device_osv          IS NOT NULL AND b.device_osv          NOT IN ('', 'null')
  AND b.connection_type     IS NOT NULL AND LOWER(b.connection_type) IN ('wifi','cellular')
  AND b.carrier             IS NOT NULL AND b.carrier             NOT IN ('', 'null')
  AND b.postal_code         IS NOT NULL AND b.postal_code         NOT IN ('', 'null')
  AND pd.major_city         IS NOT NULL
  AND pd.literacy_rate      IS NOT NULL
  AND rand() < 0.05
LIMIT 25000000;;

================================================================================
-- STEP [9]  CLEAN VALIDATION BIDS
================================================================================

-- Statement 1/2:
DROP TABLE IF EXISTS aayushi.bids_clean_val;

-- Statement 2/2:
CREATE TABLE aayushi.bids_clean_val
WITH (
    format = 'PARQUET',
    parquet_compression = 'SNAPPY',
    external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/bids_clean_val/'
) AS
SELECT DISTINCT
    TRIM(LOWER(b.device_id))                                                  AS dev_id,
    COALESCE(mm.device_maker, 'U')                                            AS dev_mk,
    COALESCE(mm.device_model, 'U')                                            AS dev_md,
    COALESCE(tc.carrier,      'U')                                            AS car,
    TRIM(LOWER(SPLIT_PART(b.device_osv, '.', 1)))                             AS os_v,
    TRIM(LOWER(b.connection_type))                                            AS con_t,
    COALESCE(TRIM(LOWER(pd.major_city)),          'U')                        AS city,
    COALESCE(TRIM(LOWER(pd.state_original)),       'U')                       AS state,
    COALESCE(TRIM(LOWER(pd.city_tier)),            'U')                       AS c_tier,
    COALESCE(TRIM(LOWER(pd.region)),               'U')                       AS geo_r,
    COALESCE(TRIM(LOWER(pd.income_bucket)),        'U')                       AS inc_b,
    COALESCE(TRIM(LOWER(pd.district_population)),  'U')                       AS dist_pop,
    COALESCE(CAST(pd.is_metro_city              AS VARCHAR), 'false')         AS metro,
    COALESCE(CAST(pd.is_state_capital           AS VARCHAR), 'false')         AS cap,
    COALESCE(CAST(pd.is_coastal                 AS VARCHAR), 'false')         AS coast,
    COALESCE(CAST(pd.is_smart_city              AS VARCHAR), 'false')         AS smart,
    COALESCE(CAST(pd.is_union_territory_capital AS VARCHAR), 'false')         AS ut_cap,
    COALESCE(CAST(pd.coastal_city               AS VARCHAR), 'false')         AS coast_c,
    COALESCE(CAST(pd.has_airport                AS VARCHAR), 'false')         AS airp,
    COALESCE(CAST(pd.has_international_airport  AS VARCHAR), 'false')         AS intl_airp,
    COALESCE(CAST(pd.has_metro_rail             AS VARCHAR), 'false')         AS metro_r,
    COALESCE(CAST(pd.has_seaport                AS VARCHAR), 'false')         AS seap,
    COALESCE(CAST(pd.major_railway_station      AS VARCHAR), 'false')         AS rail,
    COALESCE(CAST(pd.is_it_hub                  AS VARCHAR), 'false')         AS it_hub,
    COALESCE(CAST(pd.is_manufacturing_hub       AS VARCHAR), 'false')         AS mfg_hub,
    COALESCE(CAST(pd.is_financial_center        AS VARCHAR), 'false')         AS fin_hub,
    COALESCE(CAST(pd.is_textile_hub             AS VARCHAR), 'false')         AS tex_hub,
    COALESCE(CAST(pd.is_education_hub           AS VARCHAR), 'false')         AS edu_hub,
    COALESCE(CAST(pd.is_tourist_city            AS VARCHAR), 'false')         AS tour,
    COALESCE(TRY_CAST(pd.latitude                     AS DOUBLE), 0.0)        AS lat,
    COALESCE(TRY_CAST(pd.longitude                    AS DOUBLE), 0.0)        AS lon,
    COALESCE(TRY_CAST(pd.distance_to_state_capital    AS DOUBLE), 0.0)        AS dist_cap,
    COALESCE(TRY_CAST(pd.literacy_rate                AS DOUBLE), 0.0)        AS lit_r,
    COALESCE(TRY_CAST(pd.median_age_estimate          AS DOUBLE), 0.0)        AS med_age,
    COALESCE(TRY_CAST(pd.consumer_price_index         AS DOUBLE), 0.0)        AS cpi,
    COALESCE(TRY_CAST(pd.digital_payment_index        AS DOUBLE), 0.0)        AS dpi,
    COALESCE(TRY_CAST(pd.internet_penetration_state   AS DOUBLE), 0.0)        AS inet_p,
    COALESCE(TRY_CAST(pd.smartphone_penetration_state AS DOUBLE), 0.0)        AS smp_p,
    COALESCE(TRY_CAST(pd.district_population_numeric  AS BIGINT),  0)         AS dist_pop_n,
    COALESCE(TRY_CAST(pd.sex_ratio                    AS DOUBLE), 0.0)        AS sex_r,
    COALESCE(TRY_CAST(ds.months_since_launch AS INT), 0)                      AS msl,
    COALESCE(ds.price_inr, 'U')                                               AS pr_inr,
    COALESCE(TRY_CAST(ds.ram_gb     AS DOUBLE), 0.0)                          AS ram,
    COALESCE(TRY_CAST(ds.storage_gb AS DOUBLE), 0.0)                          AS stor,
    CASE
        WHEN mp.first_seen_date IS NULL THEN 'r1'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-27') < 5           THEN 'r1'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-27') BETWEEN 5  AND 14 THEN 'r2'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-27') BETWEEN 15 AND 24 THEN 'r3'
        WHEN DATE_DIFF('day', DATE_PARSE(mp.first_seen_date, '%Y%m%d'), DATE '2026-04-27') BETWEEN 25 AND 44 THEN 'r4'
        ELSE 'r5'
    END AS rec
FROM mobavenue_dsp.rtb_bids b
INNER JOIN imp_tables.pincode_data pd
    ON b.postal_code = pd.pincode
LEFT JOIN aayushi.top_makers_models mm
    ON TRIM(LOWER(b.device_manufacturer)) = mm.device_maker
   AND TRIM(LOWER(b.device_model))        = mm.device_model
LEFT JOIN aayushi.top_carriers tc
    ON TRIM(LOWER(b.carrier)) = tc.carrier
LEFT JOIN imp_tables.device_specs_iceberg ds
    ON TRIM(LOWER(b.device_manufacturer)) = TRIM(LOWER(ds.device_manufacturer))
   AND TRIM(LOWER(b.device_model))        = TRIM(LOWER(ds.device_model))
INNER JOIN master_profiles_grofers.global_device_profiles mp
    ON TRIM(LOWER(b.device_id)) = mp.device_id
WHERE b.year = 2026 AND b.month = 4 AND b.day IN (27, 28)
  AND b.device_id           IS NOT NULL AND b.device_id           NOT IN ('', 'null')
  AND b.device_model        IS NOT NULL AND b.device_model        NOT IN ('', 'null')
  AND b.device_manufacturer IS NOT NULL AND b.device_manufacturer NOT IN ('', 'null')
  AND b.device_osv          IS NOT NULL AND b.device_osv          NOT IN ('', 'null')
  AND b.connection_type     IS NOT NULL AND LOWER(b.connection_type) IN ('wifi','cellular')
  AND b.carrier             IS NOT NULL AND b.carrier             NOT IN ('', 'null')
  AND b.postal_code         IS NOT NULL AND b.postal_code         NOT IN ('', 'null')
  AND pd.major_city         IS NOT NULL
  AND pd.literacy_rate      IS NOT NULL
  AND rand() < 0.05
LIMIT 10000000;;

================================================================================
-- STEP [10]  CREATE POSITIVE SAMPLES
================================================================================

-- Statement 1/4:
DROP TABLE IF EXISTS aayushi.train_positives;

-- Statement 2/4:
CREATE TABLE aayushi.train_positives
WITH (format = 'PARQUET', external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/train_positives/')
AS SELECT *, 1 AS label FROM aayushi.organic_clean_train;

-- Statement 3/4:
DROP TABLE IF EXISTS aayushi.val_positives;

-- Statement 4/4:
CREATE TABLE aayushi.val_positives
WITH (format = 'PARQUET', external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/val_positives/')
AS SELECT *, 1 AS label FROM aayushi.organic_clean_val;;

================================================================================
-- STEP [11]  CREATE NEGATIVE SAMPLES (3:1 ratio)
================================================================================

-- Statement 1/4:
DROP TABLE IF EXISTS aayushi.train_negatives;

-- Statement 2/4:
CREATE TABLE aayushi.train_negatives
WITH (format = 'PARQUET', external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/train_negatives/')
AS
SELECT
    dev_id, dev_mk, dev_md, car,
    os_v, con_t,
    city, state, c_tier, geo_r,
    inc_b, dist_pop,
    metro, cap, coast, smart,
    ut_cap, coast_c,
    airp, intl_airp, metro_r,
    seap, rail,
    it_hub, mfg_hub, fin_hub,
    tex_hub, edu_hub, tour,
    lat, lon, dist_cap,
    lit_r, med_age, cpi,
    dpi, inet_p, smp_p,
    dist_pop_n, sex_r,
    msl, pr_inr, ram, stor, rec,
    0 AS label
FROM (
    SELECT *, ROW_NUMBER() OVER (ORDER BY RAND()) AS rn
    FROM aayushi.bids_clean_train
    WHERE dev_id NOT IN (
        SELECT dev_id FROM aayushi.train_pos_devices
        UNION
        SELECT dev_id FROM aayushi.val_pos_devices
        UNION
        SELECT dev_id FROM aayushi.test_pos_devices
    )
)
WHERE rn <= (SELECT COUNT(*) * 3 FROM aayushi.train_positives);

-- Statement 3/4:
DROP TABLE IF EXISTS aayushi.val_negatives;

-- Statement 4/4:
CREATE TABLE aayushi.val_negatives
WITH (format = 'PARQUET', external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/val_negatives/')
AS
SELECT
    dev_id, dev_mk, dev_md, car,
    os_v, con_t,
    city, state, c_tier, geo_r,
    inc_b, dist_pop,
    metro, cap, coast, smart,
    ut_cap, coast_c,
    airp, intl_airp, metro_r,
    seap, rail,
    it_hub, mfg_hub, fin_hub,
    tex_hub, edu_hub, tour,
    lat, lon, dist_cap,
    lit_r, med_age, cpi,
    dpi, inet_p, smp_p,
    dist_pop_n, sex_r,
    msl, pr_inr, ram, stor, rec,
    0 AS label
FROM (
    SELECT *, ROW_NUMBER() OVER (ORDER BY RAND()) AS rn
    FROM aayushi.bids_clean_val
    WHERE dev_id NOT IN (
        SELECT dev_id FROM aayushi.train_pos_devices
        UNION
        SELECT dev_id FROM aayushi.val_pos_devices
        UNION
        SELECT dev_id FROM aayushi.test_pos_devices
    )
)
WHERE rn <= (SELECT COUNT(*) * 3 FROM aayushi.val_positives);;

================================================================================
-- STEP [12]  CREATE BASE DATASETS
================================================================================

-- Statement 1/4:
DROP TABLE IF EXISTS aayushi.training_data;

-- Statement 2/4:
CREATE TABLE aayushi.training_data
WITH (format = 'PARQUET', external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/training_data/')
AS
SELECT * FROM aayushi.train_positives
UNION ALL
SELECT * FROM aayushi.train_negatives;

-- Statement 3/4:
DROP TABLE IF EXISTS aayushi.validation_data;

-- Statement 4/4:
CREATE TABLE aayushi.validation_data
WITH (format = 'PARQUET', external_location = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/validation_data/')
AS
SELECT * FROM aayushi.val_positives
UNION ALL
SELECT * FROM aayushi.val_negatives;;

================================================================================
-- STEP [13]  TRAINING DATA FINAL V2
================================================================================

-- Statement 1/2:
DROP TABLE IF EXISTS aayushi.training_data_final_v2;

-- Statement 2/2:
CREATE TABLE aayushi.training_data_final_v2
WITH (
    format              = 'PARQUET',
    parquet_compression = 'SNAPPY',
    external_location   = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/training_data_final_v2/'
) AS
SELECT
    td.*,
    mp.first_seen_date    AS fsd,
    mp.last_updated_date  AS lud,
    mp.invest_rate        AS inv_r,
    mp.crypto_rate        AS cry_r,
    mp.fin_rate           AS fin_r,
    mp.shop_rate          AS shp_r,
    mp.ent_rate           AS ent_r,
    mp.social_rate        AS soc_r,
    mp.edu_rate           AS edu_r,
    mp.util_rate          AS utl_r,
    mp.health_rate        AS hlt_r,
    mp.travel_rate        AS trv_r,
    mp.news_rate          AS nws_r,
    mp.food_rate          AS fd_r,
    mp.lend_rate          AS lnd_r,
    mp.qsr_rate           AS qsr_r,
    mp.ride_rate          AS rid_r,
    mp.gm_action_rate     AS gma_r,
    mp.casino_rate        AS cas_r,
    mp.word_gm_rate       AS wgm_r,
    mp.trivia_rate        AS trv2_r,
    mp.strat_rate         AS str_r,
    mp.sports_rate        AS spt_r,
    mp.sim_rpg_rate       AS rpg_r,
    mp.racing_rate        AS rac_r,
    mp.casual_rate        AS csl_r,
    mp.board_rate         AS brd_r,
    mp.arcade_rate        AS arc_r,
    mp.score_45p_cnt      AS s45_c,
    mp.score_4045_cnt     AS s4045_c,
    mp.score_3040_cnt     AS s3040_c,
    mp.score_lt30_cnt     AS slt30_c,
    mp.mainstream_cnt     AS msm_c,
    mp.popular_cnt        AS pop_c,
    mp.midtier_cnt        AS mid_c,
    mp.niche_cnt          AS nch_c,
    mp.new_cnt            AS new_c,
    mp.recent_cnt         AS rec_c,
    mp.estab_cnt          AS est_c,
    mp.veteran_cnt        AS vet_c,
    mp.kid_safe_ratio     AS kid_r,
    mp.mature_ratio       AS mat_r,
    mp.wkday_rate         AS wkd_r,
    mp.wkend_rate         AS wke_r,
    mp.day_act            AS day_a,
    mp.eve_act            AS eve_a,
    mp.night_act          AS ngt_a,
    mp.total_events       AS tot_ev,
    mp.org_events         AS org_ev,
    mp.bid_events         AS bid_ev,
    mp.total_apps         AS tot_ap,
    mp.uniq_bid_apps      AS ubid_ap,
    mp.uniq_org_apps      AS uorg_ap,
    mp.b_app_1            AS ba1,
    mp.b_app_2            AS ba2,
    mp.b_app_3            AS ba3,
    mp.b_app_4            AS ba4,
    mp.b_app_5            AS ba5,
    mp.b_gen_1            AS bg1,
    mp.b_gen_2            AS bg2,
    mp.b_gen_3            AS bg3,
    mp.b_gen_4            AS bg4,
    mp.b_gen_5            AS bg5,
    CASE WHEN mp.o_app_1 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_1 END AS oa1,
    CASE WHEN mp.o_app_2 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_2 END AS oa2,
    CASE WHEN mp.o_app_3 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_3 END AS oa3,
    CASE WHEN mp.o_app_4 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_4 END AS oa4,
    CASE WHEN mp.o_app_5 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_5 END AS oa5,
    CASE WHEN mp.o_app_1 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_1 END AS og1,
    CASE WHEN mp.o_app_2 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_2 END AS og2,
    CASE WHEN mp.o_app_3 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_3 END AS og3,
    CASE WHEN mp.o_app_4 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_4 END AS og4,
    CASE WHEN mp.o_app_5 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_5 END AS og5,
    CONCAT(td.c_tier, '_',
           CASE
               WHEN td.dpi >= 60 THEN 'high_dpi'
               WHEN td.dpi >= 30 THEN 'mid_dpi'
               ELSE 'low_dpi'
           END
    ) AS geo_dpi,
    CONCAT(td.geo_r, '_', td.inc_b)                                           AS geo_inc,
    CONCAT(td.c_tier, '_', COALESCE(NULLIF(TRIM(td.con_t), ''), 'U'))         AS geo_con,
    CASE WHEN td.metro = 'true' AND td.inc_b = 'high' THEN 1 ELSE 0 END       AS mhi_f,
    CONCAT(td.geo_r, '_',
           CASE
               WHEN td.inet_p >= 65 THEN 'high_inet'
               WHEN td.inet_p >= 50 THEN 'mid_inet'
               ELSE 'low_inet'
           END
    ) AS geo_inet,
    CONCAT(td.c_tier, '_', td.dist_pop)                                       AS ctier_pop
FROM aayushi.training_data td
INNER JOIN master_profiles_grofers.global_device_profiles mp
    ON td.dev_id = mp.device_id;;

================================================================================
-- STEP [14]  VALIDATION DATA FINAL V2
================================================================================

-- Statement 1/2:
DROP TABLE IF EXISTS aayushi.validation_data_final_v2;

-- Statement 2/2:
CREATE TABLE aayushi.validation_data_final_v2
WITH (
    format              = 'PARQUET',
    parquet_compression = 'SNAPPY',
    external_location   = 's3://mobavenue-simplismart-aws-s3-apse-sg/rtb/data/aayushi/ml_simple_shabbir_grofers/validation_data_final_v2/'
) AS
SELECT
    td.*,
    mp.first_seen_date    AS fsd,
    mp.last_updated_date  AS lud,
    mp.invest_rate        AS inv_r,
    mp.crypto_rate        AS cry_r,
    mp.fin_rate           AS fin_r,
    mp.shop_rate          AS shp_r,
    mp.ent_rate           AS ent_r,
    mp.social_rate        AS soc_r,
    mp.edu_rate           AS edu_r,
    mp.util_rate          AS utl_r,
    mp.health_rate        AS hlt_r,
    mp.travel_rate        AS trv_r,
    mp.news_rate          AS nws_r,
    mp.food_rate          AS fd_r,
    mp.lend_rate          AS lnd_r,
    mp.qsr_rate           AS qsr_r,
    mp.ride_rate          AS rid_r,
    mp.gm_action_rate     AS gma_r,
    mp.casino_rate        AS cas_r,
    mp.word_gm_rate       AS wgm_r,
    mp.trivia_rate        AS trv2_r,
    mp.strat_rate         AS str_r,
    mp.sports_rate        AS spt_r,
    mp.sim_rpg_rate       AS rpg_r,
    mp.racing_rate        AS rac_r,
    mp.casual_rate        AS csl_r,
    mp.board_rate         AS brd_r,
    mp.arcade_rate        AS arc_r,
    mp.score_45p_cnt      AS s45_c,
    mp.score_4045_cnt     AS s4045_c,
    mp.score_3040_cnt     AS s3040_c,
    mp.score_lt30_cnt     AS slt30_c,
    mp.mainstream_cnt     AS msm_c,
    mp.popular_cnt        AS pop_c,
    mp.midtier_cnt        AS mid_c,
    mp.niche_cnt          AS nch_c,
    mp.new_cnt            AS new_c,
    mp.recent_cnt         AS rec_c,
    mp.estab_cnt          AS est_c,
    mp.veteran_cnt        AS vet_c,
    mp.kid_safe_ratio     AS kid_r,
    mp.mature_ratio       AS mat_r,
    mp.wkday_rate         AS wkd_r,
    mp.wkend_rate         AS wke_r,
    mp.day_act            AS day_a,
    mp.eve_act            AS eve_a,
    mp.night_act          AS ngt_a,
    mp.total_events       AS tot_ev,
    mp.org_events         AS org_ev,
    mp.bid_events         AS bid_ev,
    mp.total_apps         AS tot_ap,
    mp.uniq_bid_apps      AS ubid_ap,
    mp.uniq_org_apps      AS uorg_ap,
    mp.b_app_1            AS ba1,
    mp.b_app_2            AS ba2,
    mp.b_app_3            AS ba3,
    mp.b_app_4            AS ba4,
    mp.b_app_5            AS ba5,
    mp.b_gen_1            AS bg1,
    mp.b_gen_2            AS bg2,
    mp.b_gen_3            AS bg3,
    mp.b_gen_4            AS bg4,
    mp.b_gen_5            AS bg5,
    CASE WHEN mp.o_app_1 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_1 END AS oa1,
    CASE WHEN mp.o_app_2 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_2 END AS oa2,
    CASE WHEN mp.o_app_3 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_3 END AS oa3,
    CASE WHEN mp.o_app_4 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_4 END AS oa4,
    CASE WHEN mp.o_app_5 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_app_5 END AS oa5,
    CASE WHEN mp.o_app_1 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_1 END AS og1,
    CASE WHEN mp.o_app_2 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_2 END AS og2,
    CASE WHEN mp.o_app_3 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_3 END AS og3,
    CASE WHEN mp.o_app_4 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_4 END AS og4,
    CASE WHEN mp.o_app_5 = 'com.grofers.customerapp' THEN 'U' ELSE mp.o_gen_5 END AS og5,
    CONCAT(td.c_tier, '_',
           CASE
               WHEN td.dpi >= 60 THEN 'high_dpi'
               WHEN td.dpi >= 30 THEN 'mid_dpi'
               ELSE 'low_dpi'
           END
    ) AS geo_dpi,
    CONCAT(td.geo_r, '_', td.inc_b)                                           AS geo_inc,
    CONCAT(td.c_tier, '_', COALESCE(NULLIF(TRIM(td.con_t), ''), 'U'))         AS geo_con,
    CASE WHEN td.metro = 'true' AND td.inc_b = 'high' THEN 1 ELSE 0 END       AS mhi_f,
    CONCAT(td.geo_r, '_',
           CASE
               WHEN td.inet_p >= 65 THEN 'high_inet'
               WHEN td.inet_p >= 50 THEN 'mid_inet'
               ELSE 'low_inet'
           END
    ) AS geo_inet,
    CONCAT(td.c_tier, '_', td.dist_pop)                                       AS ctier_pop
FROM aayushi.validation_data td
INNER JOIN master_profiles_grofers.global_device_profiles mp
    ON td.dev_id = mp.device_id;;

################################################################################
#  END OF DRY RUN — to execute, run:  python run.py --run
################################################################################
