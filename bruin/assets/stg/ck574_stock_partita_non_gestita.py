""" @bruin
name: stg.ck574_stock_partita_non_gestita
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK574 — CROSS_SOURCE: Giacenze fisiche (DM22_STOCK-FISICO): se BATCH è valorizzato il materiale deve essere
  gestito a partita (XCHPF = X di ref.SAP_EXPORT_MARC) nella divisione del plant: IT11 per UBICAZIONI-B,
  IT12 per UBICAZIONI-F. Errore anche se il materiale non è in MARC per quella divisione.
  Un esito per riga; object_key = MATNR/LGPLA/BATCH. Saltato se i file o SAP_EXPORT_MARC mancano.
  Esclusione dall'output (prd.export_stock_fisico_zip) con il flag "Escludi dall'output", attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, stock_check_sql

if __name__ == "__main__":
    run_query_check(
        check_id="CK574",
        sql=lambda cur: stock_check_sql(cur, "CK574"),
        required=[("ref", "SAP_EXPORT_MARC")],
        category="STK",
    )
