""" @bruin
name: stg.ck581_materiali_descrizione_lunghezza
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
  - ingestion.ingest_others_to_stg
description: >
  CK581 — FORMAT: Materiali (DM03A): la descrizione MAKTX non deve superare i 40 caratteri (limite di SAP), senza
  gli spazi di riempimento. Controlla le descrizioni dell'ERP (raw.S_MAKT) e quelle che prd.export_materiali_zip
  aggiunge da stg.S_MAKT_STG (materiale presente in S_MARA, lingua non già presente nell'ERP).
  Un esito per descrizione; object_key = MATNR/SPRAS. Esclusione dall'output (solo la riga della descrizione)
  con il flag "Escludi dall'output", attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import makt_check_sql, run_query_check

if __name__ == "__main__":
    run_query_check(
        check_id="CK581",
        sql=makt_check_sql,
        required=[],
        category="MAT",
    )
