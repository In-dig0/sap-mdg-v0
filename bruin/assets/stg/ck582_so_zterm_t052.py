""" @bruin
name: stg.ck582_so_zterm_t052
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_xlsx_to_ref
description: >
  CK582 — SAP_REF: Ordini di vendita (S_VBAK): condizione di pagamento ZTERM obbligatoria e presente in
  SAP_EXPORT_T052 (ZTERM), come per i clienti (CK030) e gli ordini di acquisto (CK061). Se SAP_EXPORT_T052 non
  è caricata è verificato solo il vuoto. Un esito per ordine; object_key = VBELN.
  Esclusione dall'output (prd.export_ordini_vendita_zip, ordine intero con posizioni, prezzi, schedulazioni e
  partner) con il flag "Escludi dall'output" del catalogo, attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_sap_ref_lib import run_ref_check

if __name__ == "__main__":
    run_ref_check(
        check_id="CK582",
        raw_table="S_VBAK",
        key_col="VBELN(k/*)",
        field="ZTERM",
        ref_table="SAP_EXPORT_T052",
        ref_col="ZTERM",
        category="SO",
    )
