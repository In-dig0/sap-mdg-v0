""" @bruin
name: stg.ck558_zppc_scaglione_zero
type: python
depends:
  - stg.clean_check_results
description: >
  CK558 — FORMAT: Prezzi cliente / materiale ZPPC (ZPPC_BO, ZPPC_FA: tabelle in ck_query_lib.PPC_TABLES):
  il prezzo di uno scaglione (ConditionScaleRateValue del modello SAP; nel file, senza ETag
  nell'intestazione, sotto la colonna senza nome finale) non deve essere zero.
  Con l'esclusione dall'output attiva nel catalogo (default: attivata) prd.export_prezzi_cliente_zip
  toglie solo la riga dello scaglione: la condizione resta con gli altri scaglioni
  (discarded/<tabella>_discarded.xlsx con controllo e motivo).
  Un esito per scaglione; object_key = chiave della condizione (come CK554) | ConditionScaleQuantity.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, ppc_check_sql, ppc_who

SELECT = rf"""
SELECT '{{table}}', x.object_key,
       CASE WHEN x.price ~ '^-?[0-9]+(\.[0-9]+)?$' AND x.price::numeric = 0
            THEN {ppc_who("x")} || ': scaglione da ' || x.qty || ' con prezzo [' || x.price || '] uguale a zero'
       END,
       x."_source",
       'Scaglione da ' || x.qty || ' con prezzo [' || x.price || '] diverso da zero'
FROM x"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK558",
        sql=lambda cur: ppc_check_sql(cur, SELECT, scales=True),
        required=[],
        category="PRICE",
    )
