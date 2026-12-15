""" @bruin
name: stg.ck557_zppc_prezzo
type: python
depends:
  - stg.clean_check_results
description: >
  CK557 — EXISTENCE: Prezzi cliente / materiale ZPPC (ZPPC_BO, ZPPC_FA: tabelle in ck_query_lib.PPC_TABLES):
  il prezzo della condizione (ConditionRateValueText del modello SAP; nel file, senza ETag
  nell'intestazione, sotto ConditionRateValueUnit) deve essere numerico e maggiore di zero (separatore
  decimale punto, es. 56.71); il prezzo di ogni scaglione (ConditionScaleRateValue) numerico e non negativo
  (gli scaglioni a zero li segnala CK558, che esclude solo la riga dello scaglione).
  Esclusione dall'output (prd.export_prezzi_cliente_zip, condizione intera con gli scaglioni) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
  Un esito per condizione (riga di testata); object_key come CK554.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, ppc_check_sql, ppc_who

WHO = ppc_who("x")
SELECT = rf"""
SELECT '{{table}}', x.object_key,
       CASE WHEN x.amount = '' THEN {WHO} || ': prezzo vuoto'
            WHEN x.amount !~ '^-?[0-9]+(\.[0-9]+)?$'
            THEN {WHO} || ': prezzo [' || x.amount || '] non numerico (atteso es. 56.71)'
            WHEN x.amount::numeric <= 0
            THEN {WHO} || ': prezzo [' || x.amount || '] non maggiore di zero'
            WHEN x.scale_bad IS NOT NULL
            THEN {WHO} || ': prezzi degli scaglioni non numerici o negativi: ' || x.scale_bad
       END,
       x."_source",
       'Prezzo [' || x.amount || '] maggiore di zero'
FROM x"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK557",
        sql=lambda cur: ppc_check_sql(cur, SELECT),
        required=[],
        category="PRICE",
    )
