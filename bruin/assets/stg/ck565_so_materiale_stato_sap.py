""" @bruin
name: stg.ck565_so_materiale_stato_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK565 — CROSS_SOURCE: Ordini di vendita, posizioni (S_VBAP): il materiale non deve avere in SAP,
  nell'area vendite dell'ordine (VKORG e VTWEG della testata S_VBAK), lo stato VMSTA "07" (obsoleto) o
  "08" (incompleto) (ref.SAP_EXPORT_MVKE). I materiali senza l'area vendite sono segnalati da CK564.
  Un esito per posizione; object_key = VBELN/POSNR.
  Esclusione dall'output (prd.export_ordini_vendita_zip, posizione con prezzo e schedulazione) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check

SQL = """
WITH v AS (SELECT TRIM("MATNR") AS matnr, TRIM("VKORG") AS vkorg, TRIM("VTWEG") AS vtweg,
                  MAX(TRIM(COALESCE("VMSTA", ''))) AS vmsta
           FROM ref."SAP_EXPORT_MVKE" GROUP BY 1, 2, 3),
     k AS (SELECT DISTINCT ON (1) TRIM("VBELN(k/*)") AS vbeln, TRIM("VKORG(*)") AS vkorg, TRIM("VTWEG(*)") AS vtweg
           FROM raw."S_VBAK" ORDER BY 1)
SELECT 'S_VBAP', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."POSNR(k)"),
       CASE WHEN v.vmsta IN ('07', '08')
            THEN 'Materiale [' || v.matnr || '], area vendite ' || v.vkorg || '/' || v.vtweg || ': in stato ['
                 || v.vmsta || '] in SAP (SAP_EXPORT_MVKE.VMSTA)' END,
       x."_source",
       'Materiale [' || v.matnr || '], area vendite ' || v.vkorg || '/' || v.vtweg || ': stato [' || v.vmsta || ']'
FROM raw."S_VBAP" x
JOIN k ON k.vbeln = TRIM(x."VBELN(k/*)")
JOIN v ON v.matnr = TRIM(x."MATNR(*)") AND v.vkorg = k.vkorg AND v.vtweg = k.vtweg
"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK565",
        sql=SQL,
        required=[("raw", "S_VBAK"), ("raw", "S_VBAP"), ("ref", "SAP_EXPORT_MVKE")],
        category="SO",
    )
