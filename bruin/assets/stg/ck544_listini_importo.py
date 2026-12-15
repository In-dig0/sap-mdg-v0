""" @bruin
name: stg.ck544_listini_importo
type: python
depends:
  - stg.clean_check_results
description: >
  CK544 — EXISTENCE: Listini di vendita (ZPLT_BO, ZPLT_FA in euro e ZPLT_BO_USD,
  ZPLT_FA_USD in dollari: tabelle in ck_query_lib.PRICE_TABLES):
  l'importo del prezzo (ConditionRateValueText) deve essere un numero (punto come separatore
  decimale, es. 533.00) strettamente maggiore di zero. Segnalati importi vuoti, non numerici,
  zero o negativi.
  Con l'esclusione dall'output attiva nel catalogo (default: attivata) la riga non è esportata
  (prd.export_listini_zip, discarded/<tabella>_discarded.xlsx).
  Un esito per riga; object_key = SalesOrganization|DistributionChannel|Material.
  Saltato se nessun listino è caricato.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, price_check_sql, PRICE_TABLES

SELECT = r"""
SELECT '{table}', x.object_key,
       CASE WHEN x.amount = '' THEN 'Materiale [' || x.matnr || ']: importo del prezzo vuoto'
            WHEN x.amount !~ '^-?[0-9]+(\.[0-9]+)?$'
            THEN 'Materiale [' || x.matnr || ']: importo del prezzo [' || x.amount
                 || '] non numerico (atteso es. 533.00)'
            WHEN x.amount::numeric <= 0
            THEN 'Materiale [' || x.matnr || ']: importo del prezzo [' || x.amount
                 || '] non maggiore di zero'
       END,
       x."_source",
       'Importo del prezzo [' || x.amount || '] maggiore di zero'
FROM x"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK544",
        sql=lambda cur: price_check_sql(cur, SELECT),
        required=[],
        category="PRICE",
    )
