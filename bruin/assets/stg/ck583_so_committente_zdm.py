""" @bruin
name: stg.ck583_so_committente_zdm
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_xlsx_to_ref
description: >
  CK583 — SAP_REF: Ordini di vendita (S_VBPA): se il BP SAP del committente (AG, BU_SORT2 di SAP_EXPORT_BUT000) è del
  gruppo ZDM (destinatario merci), in SAP_EXPORT_KNVP deve esserci un solo cliente che lo ha come destinatario merci
  (PARVW WE, KUNN2 = BP) nell'area vendite dell'ordine: prd.export_ordini_vendita_zip lo scrive in AG, RG e RE.
  Un esito per ordine con committente ZDM; object_key = VBELN/AG/KUNNR. Esclusione dall'output dell'ordine intero
  con il flag "Escludi dall'output" del catalogo, attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, so_zdm_check_sql

if __name__ == "__main__":
    run_query_check(
        check_id="CK583",
        sql=so_zdm_check_sql,
        required=[("raw", "S_VBPA"), ("ref", "SAP_EXPORT_BUT000")],
        category="SO",
    )
