""" @bruin
name: stg.ck561_so_cliente_in_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK561 — SAP_REF: Ordini di vendita (S_VBPA): committente (AG), destinatario merci (WE), destinatario
  fattura (RE) e pagatore (RG) devono avere un solo BP in ref.SAP_EXPORT_BUT000 con BU_SORT2 = codice.
  Il vettore (SP) è controllato da CK562. Un esito per partner; object_key = VBELN/PARVW/KUNNR.
  Esclusione dall'output (prd.export_ordini_vendita_zip, ordine intero) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check

SQL = """
WITH b AS (SELECT TRIM("BU_SORT2") AS code, COUNT(DISTINCT TRIM("PARTNER")) AS n, MIN(TRIM("PARTNER")) AS bp
           FROM ref."SAP_EXPORT_BUT000" WHERE COALESCE(TRIM("BU_SORT2"), '') <> '' GROUP BY 1)
SELECT 'S_VBPA', TRIM(x."VBELN(k/*)") || '/' || t.parvw || '/' || t.kunnr,
       CASE WHEN t.kunnr = '' THEN 'Partner (' || t.parvw || ') vuoto'
            WHEN b.code IS NULL THEN 'Partner (' || t.parvw || ') [' || t.kunnr
                 || '] non trovato in SAP (nessun BP con BU_SORT2 = codice in SAP_EXPORT_BUT000)'
            WHEN b.n > 1 THEN 'Partner (' || t.parvw || ') [' || t.kunnr || '] associato a ' || b.n
                 || ' BP SAP (BU_SORT2 in SAP_EXPORT_BUT000)'
       END,
       x."_source", 'Partner trascodificato nel BP SAP ' || b.bp
FROM raw."S_VBPA" x
CROSS JOIN LATERAL (SELECT COALESCE(TRIM(x."PARVW(k/*)"), '') AS parvw,
                           COALESCE(TRIM(x."KUNNR(k/*)"), '') AS kunnr) t
LEFT JOIN b ON b.code = t.kunnr
WHERE t.parvw <> 'SP'
"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK561",
        sql=SQL,
        required=[("raw", "S_VBPA"), ("ref", "SAP_EXPORT_BUT000")],
        category="SO",
    )
