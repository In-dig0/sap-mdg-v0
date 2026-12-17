""" @bruin
name: stg.ck578_stock_logico_fornitore_in_sap
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK578 — SAP_REF: Giacenze logiche (DM23-STOCK-LOGICO, S_MARD): se LIFNR è valorizzato deve avere un solo BP in
  ref.SAP_EXPORT_BUT000 (gruppi ZBP e ZIC), tramite BU_SORT1 o, per i fornitori 05a, REF_KUNNR e BU_SORT2:
  l'export scrive il BP SAP. Controllate solo le posizioni con LIFNR.
  Un esito per posizione; object_key = MBLNR/POSNR. Saltato se il file o SAP_EXPORT_BUT000 mancano.
  Esclusione dall'output (prd.export_stock_logico_zip) con il flag "Escludi dall'output", attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import LOGIC_ITEM, logic_check_sql, run_query_check

if __name__ == "__main__":
    run_query_check(
        check_id="CK578",
        sql=lambda cur: logic_check_sql(cur, "CK578"),
        required=[("raw", LOGIC_ITEM), ("ref", "SAP_EXPORT_BUT000")],
        category="STK",
    )
