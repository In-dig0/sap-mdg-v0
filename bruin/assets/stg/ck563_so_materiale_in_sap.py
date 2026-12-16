""" @bruin
name: stg.ck563_so_materiale_in_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK563 — CROSS_SOURCE: Ordini di vendita, posizioni (S_VBAP): il materiale MATNR deve essere in SAP
  nella divisione WERKS della posizione (ref.SAP_EXPORT_MARC). Un esito per posizione;
  object_key = VBELN/POSNR.
  Esclusione dall'output (prd.export_ordini_vendita_zip, posizione con prezzo e schedulazione) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check

SQL = """
WITH m AS (SELECT TRIM("MATNR") AS matnr, TRIM("WERKS") AS werks, MAX(TRIM(COALESCE("MMSTA", ''))) AS mmsta
           FROM ref."SAP_EXPORT_MARC" GROUP BY 1, 2)
SELECT 'S_VBAP', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."POSNR(k)"),
       CASE WHEN m.matnr IS NULL THEN 'Materiale [' || COALESCE(TRIM(x."MATNR(*)"), '') || '] divisione [' || COALESCE(TRIM(x."WERKS"), '') || '] non presente in SAP (SAP_EXPORT_MARC)' END,
       x."_source", 'Materiale [' || COALESCE(TRIM(x."MATNR(*)"), '') || '] divisione [' || COALESCE(TRIM(x."WERKS"), '') || '] presente in SAP'
FROM raw."S_VBAP" x
LEFT JOIN m ON m.matnr = TRIM(x."MATNR(*)") AND m.werks = TRIM(x."WERKS")
"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK563",
        sql=SQL,
        required=[("raw", "S_VBAP"), ("ref", "SAP_EXPORT_MARC")],
        category="SO",
    )
