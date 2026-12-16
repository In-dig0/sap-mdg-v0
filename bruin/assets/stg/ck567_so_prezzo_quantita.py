""" @bruin
name: stg.ck567_so_prezzo_quantita
type: python
depends:
  - stg.clean_check_results
description: >
  CK567 — EXISTENCE: Ordini di vendita: il prezzo KBETR (S_VBAP_COND) e la quantità WMENG (S_VBEP) devono
  essere numerici e maggiori di zero. Un esito per prezzo (object_key = VBELN/POSNR/KSCHL) e per
  schedulazione (VBELN/POSNR/ETENR).
  Esclusione dall'output (prd.export_ordini_vendita_zip, posizione con prezzo e schedulazione) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check

SQL = """
SELECT 'S_VBAP_COND', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."POSNR(k/*)") || '/' || TRIM(x."KSCHL(k/*)"),
       CASE WHEN COALESCE(TRIM(x."KBETR"), '') !~ '^-?[0-9]+([.][0-9]+)?$' THEN 'Prezzo KBETR [' || COALESCE(TRIM(x."KBETR"), '') || '] vuoto o non numerico'
            WHEN (CASE WHEN TRIM(x."KBETR") ~ '^-?[0-9]+([.][0-9]+)?$' THEN TRIM(x."KBETR")::numeric END) <= 0 THEN 'Prezzo KBETR [' || TRIM(x."KBETR") || '] non maggiore di zero' END,
       x."_source"
FROM raw."S_VBAP_COND" x
UNION ALL
SELECT 'S_VBEP', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."POSNR(k/*)") || '/' || TRIM(x."ETENR(k/*)"),
       CASE WHEN COALESCE(TRIM(x."WMENG(*)"), '') !~ '^-?[0-9]+([.][0-9]+)?$' THEN 'Quantità WMENG [' || COALESCE(TRIM(x."WMENG(*)"), '') || '] vuoto o non numerico'
            WHEN (CASE WHEN TRIM(x."WMENG(*)") ~ '^-?[0-9]+([.][0-9]+)?$' THEN TRIM(x."WMENG(*)")::numeric END) <= 0 THEN 'Quantità WMENG [' || TRIM(x."WMENG(*)") || '] non maggiore di zero' END,
       x."_source"
FROM raw."S_VBEP" x
"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK567",
        sql=SQL,
        required=[("raw", "S_VBAP_COND"), ("raw", "S_VBEP")],
        category="SO",
    )
