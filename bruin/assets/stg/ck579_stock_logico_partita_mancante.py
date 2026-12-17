""" @bruin
name: stg.ck579_stock_logico_partita_mancante
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK579 — CROSS_SOURCE: Giacenze logiche (DM23-STOCK-LOGICO, S_MARD): se il materiale è gestito a partita nella divisione
  (XCHPF = X di ref.SAP_EXPORT_MARC) CHARG deve essere valorizzato.
  Un esito per posizione; object_key = MBLNR/POSNR. Saltato se il file o SAP_EXPORT_MARC mancano.
  Esclusione dall'output (prd.export_stock_logico_zip) con il flag "Escludi dall'output", attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import LOGIC_ITEM, logic_check_sql, run_query_check

if __name__ == "__main__":
    run_query_check(
        check_id="CK579",
        sql=lambda cur: logic_check_sql(cur, "CK579"),
        required=[("raw", LOGIC_ITEM), ("ref", "SAP_EXPORT_MARC")],
        category="STK",
    )
