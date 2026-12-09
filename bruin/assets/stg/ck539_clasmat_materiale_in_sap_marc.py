""" @bruin
name: stg.ck539_clasmat_materiale_in_sap_marc
type: python
depends:
  - stg.clean_check_results
description: >
  CK539 — CROSS_SOURCE: Classificazione materiali (flusso DM02A_MM-Clasmat): il materiale
  PRODUCT dei tre file (S_CLF_MAT_KSSK_HEAD, S_CLF_MAT_AUSP_CHAR, S_CLF_MAT_AUSP_NUM) deve essere
  già migrato in SAP, cioè presente in ref.SAP_EXPORT_MARC (MATNR, in qualsiasi divisione).
  Il codice materiale SAP è uguale a quello del vecchio ERP (confronto senza spazi iniziali e
  finali). Con l'esclusione dall'output attiva nel catalogo (default: attivata) il materiale non
  è esportato in nessuno dei tre file (prd.export_clasmat_zip, discarded/<tabella>_discarded.xlsx).
  Un esito per riga; object_key = valori delle colonne chiave separati da '|'.
  Saltato se SAP_EXPORT_MARC non è caricata.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, material_in_sap_sql, clasmat_object_key, CLASMAT_KEYS, CLASMAT_MATERIAL

# tabella -> (object_key, materiale, divisione o None, filtro righe o None)
TABLES = {t: (clasmat_object_key(t), f'x."{CLASMAT_MATERIAL}"', None,
              f'COALESCE(TRIM(x."{CLASMAT_MATERIAL}"), \'\') <> \'\'') for t in CLASMAT_KEYS}

if __name__ == "__main__":
    run_query_check(
        check_id="CK539",
        sql=lambda cur: material_in_sap_sql(cur, TABLES),
        required=[("ref", "SAP_EXPORT_MARC")],
        category="CLF",
    )
