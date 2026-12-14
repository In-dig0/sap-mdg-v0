""" @bruin
name: stg.ck550_zspp_area_vendite_materiale
type: python
depends:
  - stg.clean_check_results
description: >
  CK550 — SAP_REF: Sconti ZSPP (cliente / materiale) (ZSPG_ZSPP_BO, ZSPG_ZSPP_FA: tabelle in
  ck_query_lib.COND_TABLES): il materiale deve avere in SAP l'area vendite della condizione, cioè essere
  in ref.SAP_EXPORT_MVKE con MATNR + VKORG + VTWEG uguali a Material + SalesOrganization +
  DistributionChannel. Il messaggio indica se il materiale manca del tutto in MVKE o su quali aree è aperto.
  Esclusione dall'output (prd.export_sconti_zspg_zspp_zip, condizione intera con gli scaglioni) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
  Un esito per condizione ZSPP (riga di testata); object_key come CK549.
  Saltato se SAP_EXPORT_MVKE non è caricata o è vuota.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, cond_check_sql, cond_who

WHO = cond_who("x")
SELECT = f"""
, v AS (SELECT DISTINCT TRIM("MATNR") AS matnr, TRIM("VKORG") AS vkorg, TRIM("VTWEG") AS vtweg
        FROM ref."SAP_EXPORT_MVKE"),
  aree AS (SELECT matnr, string_agg(vkorg || '/' || vtweg, ', ' ORDER BY vkorg, vtweg) AS elenco
           FROM v GROUP BY matnr)
SELECT '{{table}}', x.object_key,
       CASE
         WHEN x.matnr = '' THEN {WHO} || ': materiale vuoto'
         WHEN a.matnr IS NULL THEN {WHO} || ': materiale non presente in SAP (SAP_EXPORT_MVKE)'
         WHEN v.matnr IS NULL THEN
              {WHO} || ': area vendite non aperta per il materiale in SAP (aree aperte in SAP_EXPORT_MVKE: '
              || a.elenco || ')'
       END,
       x."_source",
       'Area vendite aperta per il materiale'
FROM x
LEFT JOIN v ON v.matnr = x.matnr AND v.vkorg = x.vkorg AND v.vtweg = x.vtweg
LEFT JOIN aree a ON a.matnr = x.matnr
WHERE x.ctype = 'ZSPP'"""


def build_sql(cur):
    cur.execute('SELECT EXISTS (SELECT 1 FROM ref."SAP_EXPORT_MVKE")')
    if not cur.fetchone()[0]:
        print("[CK550] SAP_EXPORT_MVKE vuota — controllo non eseguito")
        return None
    return cond_check_sql(cur, SELECT)


if __name__ == "__main__":
    run_query_check(
        check_id="CK550",
        sql=build_sql,
        required=[("ref", "SAP_EXPORT_MVKE")],
        category="PRICE",
    )
