""" @bruin
name: stg.ck559_zppc_prezzo_diverso
type: python
depends:
  - stg.clean_check_results
description: >
  CK559 — CROSS_TABLE: Prezzi cliente / materiale ZPPC (ZPPC_BO, ZPPC_FA: tabelle in ck_query_lib.PPC_TABLES):
  la stessa condizione (ConditionType + SalesOrganization + DistributionChannel + ShipToParty + Customer +
  Material) presente nei file di Bologna e di Faenza deve avere lo stesso prezzo e gli stessi scaglioni
  (quantità e prezzo; confronto numerico del prezzo se entrambi numerici). In SAP la condizione è una sola
  per chiave: il file caricato per ultimo sovrascrive l'altro o va in errore.
  Segnalata la condizione di ogni file, con i valori dell'altro.
  Solo segnalazione (gravità Warning): nessuna esclusione dall'output.
  Un esito per condizione presente in più file; object_key come CK554.
  Saltato se sono caricati meno di due file.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, ppc_check_sql, ppc_tables, ppc_rows_sql, ppc_who

IS_NUM = "{a} ~ '^-?[0-9]+(\\.[0-9]+)?$'"
SAME_PRICE = (f"CASE WHEN {IS_NUM.format(a='p.amount')} AND {IS_NUM.format(a='x.amount')} "
              "THEN p.amount::numeric = x.amount::numeric ELSE p.amount = x.amount END")
DESCR = "'prezzo [' || {a}.amount || ']' || COALESCE(', scaglioni [' || {a}.scales || ']', '')"


def build_sql(cur):
    tables = ppc_tables(cur)
    if len(tables) < 2:
        print("[CK559] meno di due file ZPPC caricati — controllo non eseguito")
        return None
    allp = "\n             UNION ALL ".join(
        f"SELECT '{t}' AS tbl, o.object_key, o.amount, o.scales FROM ({ppc_rows_sql(cur, t)}) o" for t in tables)
    select = f"""
, allp AS ({allp}),
  diff AS (SELECT x.object_key,
                  bool_or(NOT ({SAME_PRICE}) OR p.scales IS DISTINCT FROM x.scales) AS different,
                  string_agg(DISTINCT p.tbl || ' ' || {DESCR.format(a="p")}, '; ') AS elenco
           FROM x
           JOIN allp p ON p.tbl <> '{{table}}' AND p.object_key = x.object_key
           GROUP BY x.object_key)
SELECT '{{table}}', d.object_key,
       CASE WHEN d.different
            THEN {ppc_who("x")} || ': ' || {DESCR.format(a="x")} || ' diverso negli altri file: ' || d.elenco
       END,
       x."_source",
       {ppc_who("x")} || ': stessa condizione negli altri file (' || d.elenco || ')'
FROM x
JOIN diff d ON d.object_key = x.object_key"""
    return ppc_check_sql(cur, select)


if __name__ == "__main__":
    run_query_check(
        check_id="CK559",
        sql=build_sql,
        required=[],
        category="PRICE",
    )
