""" @bruin
name: stg.ck552_zspg_zspp_sconto_positivo
type: python
depends:
  - stg.clean_check_results
description: >
  CK552 — FORMAT: Sconti ZSPG / ZSPP (ZSPG_ZSPP_BO, ZSPG_ZSPP_FA: tabelle in ck_query_lib.COND_TABLES): il
  valore dello sconto (ConditionRateValueText della testata) deve essere numerico e non positivo, e così
  i valori degli scaglioni (ConditionScaleRateValue); un valore positivo in SAP è una maggiorazione.
  Gravità Warning. Esclusione dall'output (prd.export_sconti_zspg_zspp_zip, condizione intera con gli
  scaglioni) con il flag "Escludi dall'output" del catalogo, attivo di default.
  Un esito per condizione (riga di testata); object_key come CK549.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, cond_check_sql, cond_who

WHO = cond_who("x")
SELECT = f"""
SELECT '{{table}}', x.object_key,
       CASE
         WHEN x.amount = '' THEN {WHO} || ': sconto senza valore'
         WHEN x.amount !~ '^-?[0-9]+(\\.[0-9]+)?$' THEN
              {WHO} || ': sconto [' || x.amount || '] non numerico (atteso es. -50.00)'
         WHEN x.amount::numeric > 0 THEN
              {WHO} || ': sconto positivo [' || x.amount || '] (atteso es. -50.00; in SAP è una maggiorazione)'
         WHEN x.scale_pos IS NOT NULL THEN
              {WHO} || ': scaglioni con sconto positivo [' || x.scale_pos || '] (in SAP è una maggiorazione)'
       END,
       x."_source",
       'Sconto non positivo'
FROM x"""


def build_sql(cur):
    return cond_check_sql(cur, SELECT)


if __name__ == "__main__":
    run_query_check(
        check_id="CK552",
        sql=build_sql,
        required=[],
        category="PRICE",
    )
