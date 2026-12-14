""" @bruin
name: stg.ck553_zspg_zspp_valore_diverso
type: python
depends:
  - stg.clean_check_results
description: >
  CK553 — CROSS_TABLE: Sconti ZSPG / ZSPP (ZSPG_ZSPP_BO, ZSPG_ZSPP_FA: tabelle in ck_query_lib.COND_TABLES):
  la stessa condizione (ConditionType + SalesOrganization + DistributionChannel + ShipToParty + Customer +
  MaterialPricingGroup + Material) presente nei file di Bologna e di Faenza deve avere lo stesso valore
  di testata (confronto numerico se entrambi numerici; gli scaglioni non sono confrontati). In SAP la
  condizione è una sola per chiave: il file caricato per ultimo sovrascrive l'altro o va in errore.
  Segnalata la condizione di ogni file, con i valori degli altri.
  Solo segnalazione (gravità Warning): nessuna esclusione dall'output.
  Un esito per condizione (riga di testata); object_key come CK549.
  Saltato se sono caricati meno di due file.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, cond_check_sql, cond_tables, cond_rows_sql, cond_who

IS_NUM = "{a} ~ '^-?[0-9]+(\\.[0-9]+)?$'"
DIFFERENT = (f"CASE WHEN {IS_NUM.format(a='p.amount')} AND {IS_NUM.format(a='x.amount')} "
             "THEN p.amount::numeric <> x.amount::numeric ELSE p.amount <> x.amount END")


def build_sql(cur):
    tables = cond_tables(cur)
    if len(tables) < 2:
        print("[CK553] meno di due file ZSPG / ZSPP caricati — controllo non eseguito")
        return None
    allp = "\n             UNION ALL ".join(
        f"SELECT '{t}' AS tbl, o.object_key, o.amount FROM ({cond_rows_sql(cur, t)}) o" for t in tables)
    select = f"""
, allp AS ({allp}),
  diff AS (SELECT x.object_key, string_agg(DISTINCT p.tbl || ' [' || p.amount || ']', ', ') AS elenco
           FROM x
           JOIN allp p ON p.tbl <> '{{table}}' AND p.object_key = x.object_key
           WHERE {DIFFERENT}
           GROUP BY x.object_key)
SELECT '{{table}}', x.object_key,
       CASE WHEN d.object_key IS NOT NULL
            THEN {cond_who("x")} || ': sconto [' || x.amount || '] diverso negli altri file: ' || d.elenco
       END,
       x."_source",
       'Sconto senza differenze con gli altri file'
FROM x
LEFT JOIN diff d ON d.object_key = x.object_key"""
    return cond_check_sql(cur, select)


if __name__ == "__main__":
    run_query_check(
        check_id="CK553",
        sql=build_sql,
        required=[],
        category="PRICE",
    )
