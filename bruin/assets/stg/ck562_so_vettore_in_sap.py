""" @bruin
name: stg.ck562_so_vettore_in_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK562 — SAP_REF: Ordini di vendita (S_VBPA): il vettore (PARVW = SP) deve avere un solo BP in
  ref.SAP_EXPORT_BUT000 con BU_SORT1 = codice (i BP fornitori e vettori hanno il codice del vecchio ERP
  in BU_SORT1, i clienti in BU_SORT2). Un esito per vettore; object_key = VBELN/PARVW/KUNNR.
  Esclusione dall'output (prd.export_ordini_vendita_zip, solo la riga SP, l'ordine resta) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check

SQL = """
WITH b AS (SELECT TRIM("BU_SORT1") AS code, COUNT(DISTINCT TRIM("PARTNER")) AS n, MIN(TRIM("PARTNER")) AS bp
           FROM ref."SAP_EXPORT_BUT000" WHERE COALESCE(TRIM("BU_SORT1"), '') <> '' GROUP BY 1)
SELECT 'S_VBPA', TRIM(x."VBELN(k/*)") || '/' || t.parvw || '/' || t.kunnr,
       CASE WHEN t.kunnr = '' THEN 'Vettore (' || t.parvw || ') vuoto'
            WHEN b.code IS NULL THEN 'Vettore (' || t.parvw || ') [' || t.kunnr
                 || '] non trovato in SAP (nessun BP con BU_SORT1 = codice in SAP_EXPORT_BUT000)'
            WHEN b.n > 1 THEN 'Vettore (' || t.parvw || ') [' || t.kunnr || '] associato a ' || b.n
                 || ' BP SAP (BU_SORT1 in SAP_EXPORT_BUT000)'
       END,
       x."_source", 'Vettore trascodificato nel BP SAP ' || b.bp
FROM raw."S_VBPA" x
CROSS JOIN LATERAL (SELECT COALESCE(TRIM(x."PARVW(k/*)"), '') AS parvw,
                           COALESCE(TRIM(x."KUNNR(k/*)"), '') AS kunnr) t
LEFT JOIN b ON b.code = t.kunnr
WHERE t.parvw = 'SP'
"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK562",
        sql=SQL,
        required=[("raw", "S_VBPA"), ("ref", "SAP_EXPORT_BUT000")],
        category="SO",
    )
