/* @bruin
name: stg.ck427_zdm_fornitori_ruoli
type: pg.sql
depends:
  - stg.clean_check_results
description: >
  CK427 — CROSS_TABLE: Fornitori destinatari merci (flusso DM06-02b ZDM-Fornitori): ogni
  LIFNR(k/*) di S_SUPPL_GEN#ZDM_DatiGenerali deve avere almeno un ruolo BP_ROLE(k/*) in
  S_ROLES#ZDM_RuoliFornitori a parità di LIFNR(k/*). Un esito per codice fornitore.
connection: mdg_postgres
@bruin */

INSERT INTO stg.check_results (
    source_table, category, object_key, check_id,
    message, status, run_id, zip_source, created_at
)
SELECT
    'S_SUPPL_GEN#ZDM_DatiGenerali'               AS source_table,
    'BP'                                         AS category,
    g."LIFNR(k/*)"                               AS object_key,
    'CK427'                                      AS check_id,
    CASE
        WHEN NOT g.ha_ruolo
            THEN 'Fornitore destinatario merci [' || g."LIFNR(k/*)" || '] senza ruolo in S_ROLES#ZDM_RuoliFornitori'
        ELSE 'Ok'
    END                                          AS message,
    CASE
        WHEN NOT g.ha_ruolo
            THEN (SELECT severity FROM stg.check_catalog WHERE check_id = 'CK427')
        ELSE 'Ok'
    END                                          AS status,
    (SELECT run_id::integer FROM stg.pipeline_runs
     WHERE status = 'running'
     ORDER BY started_at DESC LIMIT 1)           AS run_id,
    g."_source"                                  AS zip_source,
    NOW()                                        AS created_at
FROM (
    SELECT DISTINCT s."LIFNR(k/*)", s."_source",
           EXISTS (
               SELECT 1 FROM raw."S_ROLES#ZDM_RuoliFornitori" r
               WHERE TRIM(r."LIFNR(k/*)") = TRIM(s."LIFNR(k/*)")
                 AND COALESCE(TRIM(r."BP_ROLE(k/*)"), '') <> ''
           ) AS ha_ruolo
    FROM raw."S_SUPPL_GEN#ZDM_DatiGenerali" s
    WHERE COALESCE(TRIM(s."LIFNR(k/*)"), '') <> ''
) g
WHERE (
    SELECT COALESCE(is_active, FALSE)
    FROM stg.check_catalog WHERE check_id = 'CK427'
)
;
