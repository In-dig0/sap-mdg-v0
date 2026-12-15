""" @bruin
name: stg.ck555_zppc_materiale_in_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK555 — CROSS_SOURCE: Prezzi cliente / materiale ZPPC (ZPPC_BO, ZPPC_FA: tabelle in
  ck_query_lib.PPC_TABLES): il materiale (Material) deve essere già migrato in SAP, cioè presente in
  ref.SAP_EXPORT_MARA (MATNR). Confronto senza spazi iniziali e finali.
  Esclusione dall'output (prd.export_prezzi_cliente_zip, condizione intera con gli scaglioni) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
  Un esito per condizione (riga di testata); object_key come CK554.
  Saltato se SAP_EXPORT_MARA non è caricata.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, ppc_check_sql, ppc_who

WHO = ppc_who("x")
SELECT = f"""
SELECT '{{table}}', x.object_key,
       CASE WHEN x.matnr = '' THEN {WHO} || ': materiale vuoto'
            WHEN m.matnr IS NULL THEN {WHO} || ': materiale non presente in SAP (SAP_EXPORT_MARA)'
       END,
       x."_source",
       'Materiale [' || x.matnr || '] presente in SAP'
FROM x
LEFT JOIN (SELECT DISTINCT TRIM("MATNR") AS matnr FROM ref."SAP_EXPORT_MARA") m ON m.matnr = x.matnr"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK555",
        sql=lambda cur: ppc_check_sql(cur, SELECT),
        required=[("ref", "SAP_EXPORT_MARA")],
        category="PRICE",
    )
