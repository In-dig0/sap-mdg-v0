""" @bruin
name: stg.ck573_stock_ubicazione_in_sap
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK573 — SAP_REF: Giacenze fisiche (DM22_STOCK-FISICO): l'ubicazione LGPLA deve esistere in SAP
  (ref.SAP_EXPORT_LAGP, chiave LGNUM + LGPLA) nel magazzino del plant: SB01 per UBICAZIONI-B (Sala
  Bolognese), FA01 per UBICAZIONI-F (Faenza).
  Un esito per riga; object_key = MATNR/LGPLA/BATCH. Saltato se i file o SAP_EXPORT_LAGP mancano.
  Esclusione dall'output (prd.export_stock_fisico_zip) con il flag "Escludi dall'output", attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, stock_check_sql

if __name__ == "__main__":
    run_query_check(
        check_id="CK573",
        sql=lambda cur: stock_check_sql(cur, "CK573"),
        required=[("ref", "SAP_EXPORT_LAGP")],
        category="STK",
    )
