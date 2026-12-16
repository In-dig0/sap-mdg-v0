""" @bruin
name: stg.ck560_so_orphans
type: python
depends:
  - stg.clean_check_results
description: >
  CK560 — CROSS_TABLE: Ordini di vendita (DM25_SD-OrdVen): ogni testata (S_VBAK) deve avere almeno una
  posizione (S_VBAP), ogni posizione la testata, il prezzo (S_VBAP_COND) e la schedulazione (S_VBEP);
  prezzi e schedulazioni devono avere la posizione, i partner (S_VBPA) la testata.
  Un esito per riga; object_key = VBELN, VBELN/POSNR oppure VBELN/PARVW/KUNNR.
  Esclusione dall'output (prd.export_ordini_vendita_zip, ordine senza posizioni, posizione incompleta, righe orfane) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check

SQL = """
WITH k AS (SELECT DISTINCT TRIM("VBELN(k/*)") AS v FROM raw."S_VBAK"),
     p AS (SELECT DISTINCT TRIM("VBELN(k/*)") AS v, TRIM("POSNR(k)") AS n FROM raw."S_VBAP"),
     pv AS (SELECT DISTINCT v FROM p),
     c AS (SELECT DISTINCT TRIM("VBELN(k/*)") AS v, TRIM("POSNR(k/*)") AS n FROM raw."S_VBAP_COND"),
     e AS (SELECT DISTINCT TRIM("VBELN(k/*)") AS v, TRIM("POSNR(k/*)") AS n FROM raw."S_VBEP")
SELECT 'S_VBAK', TRIM(x."VBELN(k/*)"),
       CASE WHEN pv.v IS NULL THEN 'Ordine senza posizioni in S_VBAP' END, x."_source"
FROM raw."S_VBAK" x LEFT JOIN pv ON pv.v = TRIM(x."VBELN(k/*)")
UNION ALL
SELECT 'S_VBAP', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."POSNR(k)"),
       NULLIF(CONCAT_WS(', ',
           CASE WHEN k.v IS NULL THEN 'posizione senza testata in S_VBAK' END,
           CASE WHEN c.v IS NULL THEN 'posizione senza prezzo in S_VBAP_COND' END,
           CASE WHEN e.v IS NULL THEN 'posizione senza schedulazione in S_VBEP' END), ''), x."_source"
FROM raw."S_VBAP" x
LEFT JOIN k ON k.v = TRIM(x."VBELN(k/*)")
LEFT JOIN c ON c.v = TRIM(x."VBELN(k/*)") AND c.n = TRIM(x."POSNR(k)")
LEFT JOIN e ON e.v = TRIM(x."VBELN(k/*)") AND e.n = TRIM(x."POSNR(k)")
UNION ALL
SELECT 'S_VBAP_COND', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."POSNR(k/*)"),
       CASE WHEN p.v IS NULL THEN 'Prezzo senza posizione in S_VBAP' END, x."_source"
FROM raw."S_VBAP_COND" x LEFT JOIN p ON p.v = TRIM(x."VBELN(k/*)") AND p.n = TRIM(x."POSNR(k/*)")
UNION ALL
SELECT 'S_VBEP', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."POSNR(k/*)"),
       CASE WHEN p.v IS NULL THEN 'Schedulazione senza posizione in S_VBAP' END, x."_source"
FROM raw."S_VBEP" x LEFT JOIN p ON p.v = TRIM(x."VBELN(k/*)") AND p.n = TRIM(x."POSNR(k/*)")
UNION ALL
SELECT 'S_VBPA', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."PARVW(k/*)") || '/' || COALESCE(TRIM(x."KUNNR(k/*)"), ''),
       CASE WHEN k.v IS NULL THEN 'Partner senza testata in S_VBAK' END, x."_source"
FROM raw."S_VBPA" x LEFT JOIN k ON k.v = TRIM(x."VBELN(k/*)")
"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK560",
        sql=SQL,
        required=[("raw", "S_VBAK"), ("raw", "S_VBAP"), ("raw", "S_VBAP_COND"), ("raw", "S_VBEP"), ("raw", "S_VBPA")],
        category="SO",
    )
