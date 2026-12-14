""" @bruin
name: stg.ck551_zspg_gruppo_prezzi
type: python
depends:
  - stg.clean_check_results
description: >
  CK551 — SAP_REF: Sconti ZSPG (cliente / gruppo prezzi materiale) (ZSPG_ZSPP_BO, ZSPG_ZSPP_FA: tabelle in
  ck_query_lib.COND_TABLES): il gruppo prezzi materiale (MaterialPricingGroup) deve essere valorizzato e
  presente nell'anagrafica dei gruppi prezzi di SAP (ref.SAP_EXPORT_T178, KONDM).
  Esclusione dall'output (prd.export_sconti_zspg_zspp_zip) con il flag "Escludi dall'output" del
  catalogo, attivo di default.
  Un esito per condizione ZSPG; object_key come CK549.
  Saltato se SAP_EXPORT_T178 non è caricata.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, cond_check_sql, cond_who

WHO = cond_who("x")
SELECT = f"""
SELECT '{{table}}', x.object_key,
       CASE
         WHEN x.kondm = '' THEN {WHO} || ': gruppo prezzi materiale vuoto'
         WHEN NOT EXISTS (SELECT 1 FROM ref."SAP_EXPORT_T178" g WHERE TRIM(g."KONDM") = x.kondm) THEN
              {WHO} || ': gruppo prezzi materiale non presente in SAP (SAP_EXPORT_T178)'
       END,
       x."_source",
       'Gruppo prezzi materiale presente in SAP'
FROM x
WHERE x.ctype = 'ZSPG'"""


def build_sql(cur):
    return cond_check_sql(cur, SELECT)


if __name__ == "__main__":
    run_query_check(
        check_id="CK551",
        sql=build_sql,
        required=[("ref", "SAP_EXPORT_T178")],
        category="PRICE",
    )
