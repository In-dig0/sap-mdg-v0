/* @bruin
name: stg.ck428_bom_item_componente_duplicato
type: pg.sql
depends:
  - stg.clean_check_results
description: >
  CK428 — CROSS_TABLE: Distinte base: un componente (IDNRK) non deve comparire più volte nella
  stessa distinta (MATNR + WERKS + STLAN + STLAL) con posizioni diverse.
  La prima occorrenza (POSNR più basso) è Ok, le successive sono in errore. Un esito per
  posizione di S_BOM_ITEM con componente valorizzato; object_key
  MATNR|WERKS|STLAN|STLAL|POSNR.
connection: mdg_postgres
@bruin */

INSERT INTO stg.check_results (
    source_table, category, object_key, check_id,
    message, status, run_id, zip_source, created_at
)
WITH occ AS (
    SELECT
        item.*,
        ROW_NUMBER() OVER w                         AS n_occ,
        FIRST_VALUE(item."POSNR(*)") OVER w         AS first_posnr,
        COUNT(*) OVER (PARTITION BY item."MATNR(k/*)", item."WERKS(k)", item."STLAN(k/*)",
                                    item."STLAL(k/*)", TRIM(item."IDNRK")) AS n_tot
    FROM raw."S_BOM_ITEM" item
    WHERE TRIM(COALESCE(item."IDNRK", '')) <> ''
    WINDOW w AS (
        PARTITION BY item."MATNR(k/*)", item."WERKS(k)", item."STLAN(k/*)",
                     item."STLAL(k/*)", TRIM(item."IDNRK")
        ORDER BY item."POSNR(*)"::bigint, item."ITMID(k/*)"
    )
)
SELECT
    'S_BOM_ITEM'                                    AS source_table,
    'BOM'                                           AS category,
    occ."MATNR(k/*)" || '|' || occ."WERKS(k)" || '|' || occ."STLAN(k/*)" || '|'
        || occ."STLAL(k/*)" || '|' || occ."POSNR(*)" AS object_key,
    'CK428'                                         AS check_id,
    CASE
        WHEN occ.n_occ > 1
            THEN 'Componente [' || TRIM(occ."IDNRK") || '] presente ' || occ.n_tot
                 || ' volte nella distinta: posizione [' || occ."POSNR(*)"
                 || '] duplicata della posizione [' || occ.first_posnr || ']'
        ELSE 'Ok'
    END                                             AS message,
    CASE
        WHEN occ.n_occ > 1
            THEN (SELECT severity FROM stg.check_catalog WHERE check_id = 'CK428')
        ELSE 'Ok'
    END                                             AS status,
    (SELECT run_id::integer FROM stg.pipeline_runs
     WHERE status = 'running'
     ORDER BY started_at DESC LIMIT 1)              AS run_id,
    occ."_source"                                   AS zip_source,
    NOW()                                           AS created_at
FROM occ
WHERE (
    SELECT COALESCE(is_active, FALSE)
    FROM stg.check_catalog WHERE check_id = 'CK428'
)
;
