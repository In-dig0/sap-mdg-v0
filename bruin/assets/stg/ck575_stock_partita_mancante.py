""" @bruin
name: stg.ck575_stock_partita_mancante
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK575 — CROSS_SOURCE: Giacenze fisiche (DM22_STOCK-FISICO): se il materiale è gestito a partita (XCHPF = X di
  ref.SAP_EXPORT_MARC) nella divisione del plant (IT11 per UBICAZIONI-B, IT12 per UBICAZIONI-F) BATCH deve
  essere valorizzato.
  Un esito per riga; object_key = MATNR/LGPLA/BATCH. Saltato se i file o SAP_EXPORT_MARC mancano.
  Esclusione dall'output (prd.export_stock_fisico_zip) con il flag "Escludi dall'output", attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, stock_check_sql

if __name__ == "__main__":
    run_query_check(
        check_id="CK575",
        sql=lambda cur: stock_check_sql(cur, "CK575"),
        required=[("ref", "SAP_EXPORT_MARC")],
        category="STK",
    )
