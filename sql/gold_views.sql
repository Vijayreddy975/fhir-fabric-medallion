-- Gold layer: reporting views on the Lakehouse SQL analytics endpoint (Fabric_Learning).
-- Run once in the SQL endpoint query editor. Views read current rows from the SCD2 silver tables.

CREATE SCHEMA gold;
GO

CREATE OR ALTER VIEW gold.dim_patient AS
SELECT
    patient_id,
    LTRIM(RTRIM(CONCAT(given_name, ' ', family_name))) AS patient_name,
    gender,
    birth_date,
    age_years,
    CASE
        WHEN age_years IS NULL THEN 'Unknown'
        WHEN age_years < 18 THEN '0-17'
        WHEN age_years < 35 THEN '18-34'
        WHEN age_years < 50 THEN '35-49'
        WHEN age_years < 65 THEN '50-64'
        ELSE '65+'
    END AS age_band,
    is_deceased,
    city,
    state,
    country,
    marital_status,
    effective_from AS valid_since
FROM (
    SELECT *,
        CASE WHEN birth_date IS NULL OR birth_date > CAST(GETDATE() AS date) THEN NULL
             ELSE DATEDIFF(YEAR, birth_date, CAST(GETDATE() AS date))
                  - CASE WHEN DATEADD(YEAR, DATEDIFF(YEAR, birth_date, CAST(GETDATE() AS date)), birth_date) > CAST(GETDATE() AS date)
                         THEN 1 ELSE 0 END
        END AS age_years
    FROM dbo.silver_patient
    WHERE is_current = 1
) p;
GO

CREATE OR ALTER VIEW gold.fact_encounter AS
SELECT
    e.encounter_id,
    e.patient_id,
    e.encounter_status,
    e.class_code,
    e.class_display,
    e.encounter_type,
    e.reason,
    e.service_provider,
    e.period_start,
    e.period_end,
    CAST(e.period_start AS date) AS encounter_date,
    CASE WHEN e.period_end >= e.period_start
         THEN DATEDIFF(MINUTE, e.period_start, e.period_end) / 60.0 END AS duration_hours
FROM dbo.silver_encounter e
WHERE e.is_current = 1;
GO

CREATE OR ALTER VIEW gold.fact_observation AS
SELECT
    o.observation_id,
    o.patient_id,
    o.encounter_id,
    o.observation_status,
    o.category,
    o.observation_code,
    o.observation_name,
    o.effective_at,
    CAST(o.effective_at AS date) AS observation_date,
    o.value_num,
    o.value_unit,
    o.value_text,
    o.interpretation
FROM dbo.silver_observation o
WHERE o.is_current = 1;
GO

CREATE OR ALTER VIEW gold.fact_condition AS
SELECT
    c.condition_id,
    c.patient_id,
    c.encounter_id,
    c.clinical_status,
    c.verification_status,
    c.category,
    c.severity,
    c.condition_code,
    c.condition_name,
    c.onset_at,
    c.abated_at,
    c.recorded_date
FROM dbo.silver_condition c
WHERE c.is_current = 1;
GO

CREATE OR ALTER VIEW gold.vw_patient_summary AS
SELECT
    p.patient_id,
    p.patient_name,
    p.gender,
    p.age_band,
    ISNULL(e.encounters, 0)   AS encounters,
    ISNULL(o.observations, 0) AS observations,
    ISNULL(c.conditions, 0)   AS conditions,
    ISNULL(c.active_conditions, 0) AS active_conditions,
    e.last_encounter_at
FROM gold.dim_patient p
LEFT JOIN (SELECT patient_id, COUNT(*) AS encounters, MAX(period_start) AS last_encounter_at
           FROM gold.fact_encounter GROUP BY patient_id) e ON e.patient_id = p.patient_id
LEFT JOIN (SELECT patient_id, COUNT(*) AS observations
           FROM gold.fact_observation GROUP BY patient_id) o ON o.patient_id = p.patient_id
LEFT JOIN (SELECT patient_id, COUNT(*) AS conditions,
                  SUM(CASE WHEN clinical_status = 'active' THEN 1 ELSE 0 END) AS active_conditions
           FROM gold.fact_condition GROUP BY patient_id) c ON c.patient_id = p.patient_id;
GO

-- SCD2 history, useful to show versioning
CREATE OR ALTER VIEW gold.vw_patient_history AS
SELECT patient_id, given_name, family_name, gender, city, marital_status,
       source_version_id, effective_from, effective_to, is_current, record_hash
FROM dbo.silver_patient;
GO

-- load monitoring from the control tables
CREATE OR ALTER VIEW gold.vw_load_monitor AS
SELECT run_id, resource_type, load_date,
       COUNT(*)              AS api_calls,
       SUM(entry_count)      AS records_received,
       MIN(api_called_at)    AS first_call_at,
       MAX(file_saved_at)    AS last_saved_at
FROM dbo.ctl_api_call_log
GROUP BY run_id, resource_type, load_date;
GO
