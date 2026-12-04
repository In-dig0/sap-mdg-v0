""" @bruin
name: stg.ck538_contratti_materiale_stato_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK538 — CROSS_SOURCE: Contratti di acquisto (DM14_CONTRATTI, S_EKPO#CONTRATTI): il materiale
  MATNR non deve avere in SAP, nella divisione WERKS della posizione, lo stato specifico di
  divisione MMSTA "07" o "08" (ref.SAP_EXPORT_MARC, MATNR + WERKS; confronto senza spazi
  iniziali e finali). Un esito per posizione con materiale; le posizioni il cui materiale non è
  in SAP_EXPORT_MARC nella divisione sono Ok (non sono oggetto di questo controllo).
  Con l'esclusione dall'output attiva nel catalogo (default: attivata) le posizioni in errore non
  sono esportate (prd.export_contratti_zip: righe di S_EKPO, S_EKKN e ZS_SCALES della posizione).
  Chiave: LEGACY_NUMBER|EBELP. Saltato se SAP_EXPORT_MARC o i contratti non sono caricati.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check

TABLE = "S_EKPO#CONTRATTI"
BLOCKED_STATUSES = ("07", "08")

SQL = f"""
WITH marc AS (
    SELECT TRIM("MATNR") AS matnr, TRIM("WERKS") AS werks, MAX(TRIM(COALESCE("MMSTA", ''))) AS mmsta
    FROM ref."SAP_EXPORT_MARC"
    GROUP BY 1, 2
)
SELECT
    '{TABLE}',
    TRIM(p."LEGACY_NUMBER(k/*)") || '|' || TRIM(p."EBELP(k/*)"),
    CASE WHEN m.mmsta IN {BLOCKED_STATUSES}
         THEN 'Materiale [' || TRIM(p."MATNR") || '] divisione [' || TRIM(COALESCE(p."WERKS", ''))
              || '] in stato [' || m.mmsta || '] in SAP (SAP_EXPORT_MARC.MMSTA)'
    END,
    p."_source",
    CASE WHEN m.matnr IS NULL
         THEN 'Materiale [' || TRIM(p."MATNR") || '] divisione [' || TRIM(COALESCE(p."WERKS", ''))
              || '] non presente in SAP_EXPORT_MARC'
         ELSE 'Materiale [' || TRIM(p."MATNR") || '] divisione [' || TRIM(COALESCE(p."WERKS", ''))
              || '] stato [' || m.mmsta || ']'
    END
FROM raw."{TABLE}" p
LEFT JOIN marc m ON m.matnr = TRIM(p."MATNR") AND m.werks = TRIM(COALESCE(p."WERKS", ''))
WHERE COALESCE(TRIM(p."MATNR"), '') <> ''
"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK538",
        sql=SQL,
        required=[("ref", "SAP_EXPORT_MARC"), ("raw", TABLE)],
        category="CONTR",
    )
