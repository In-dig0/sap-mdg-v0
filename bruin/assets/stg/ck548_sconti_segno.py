""" @bruin
name: stg.ck548_sconti_segno
type: python
depends:
  - stg.clean_check_results
description: >
  CK548 — FORMAT: Sconti cliente (ZSPT_BO, ZSPT_FA: tabelle in ck_query_lib.DISCOUNT_TABLES): il valore
  dello sconto deve essere numerico (es. -50.00) e negativo; un valore positivo in SAP è una
  maggiorazione. L'intestazione dei file dell'ERP non ha la colonna ETag, quindi il valore è sotto
  ConditionRateValueUnit (ck_query_lib.discount_amount_col).
  Gravità Warning. Esclusione dall'output facoltativa (prd.export_sconti_zip): solo con il controllo
  attivo e il flag "Escludi dall'output" attivo nel catalogo, attivato di default.
  Un esito per riga; object_key = SalesOrganization|DistributionChannel|ShipToParty|Customer.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, discount_check_sql

SELECT = """
SELECT '{table}', x.object_key,
       CASE
         WHEN x.amount = '' THEN who || ': sconto ' || x.ctype || ' senza valore'
         WHEN x.amount !~ '^-?[0-9]+(\\.[0-9]+)?$' THEN
              who || ': sconto ' || x.ctype || ' [' || x.amount || '] non numerico (atteso es. -50.00)'
         WHEN x.amount::numeric >= 0 THEN
              who || ': sconto ' || x.ctype || ' [' || x.amount || '] non negativo (atteso es. -50.00; '
              || 'un valore positivo in SAP è una maggiorazione)'
       END,
       x."_source",
       'Sconto negativo'
FROM x
CROSS JOIN LATERAL (SELECT 'Cliente [' || CASE WHEN x.customer <> '' THEN x.customer ELSE x.shipto END
                           || '], area vendite ' || x.vkorg || '/' || x.vtweg AS who) w"""


def build_sql(cur):
    return discount_check_sql(cur, SELECT)


if __name__ == "__main__":
    run_query_check(
        check_id="CK548",
        sql=build_sql,
        required=[],
        category="PRICE",
    )
