""" @bruin
name: stg.ck545_listini_prezzo_diverso
type: python
depends:
  - stg.clean_check_results
description: >
  CK545 — CROSS_TABLE: Listini di vendita (ZPLT_BO, ZPLT_FA in euro e ZPLT_BO_USD,
  ZPLT_FA_USD in dollari: tabelle in ck_query_lib.PRICE_TABLES):
  lo stesso prezzo (ConditionType + SalesOrganization + DistributionChannel + Material, nella stessa
  divisa TransactionCurrency: i listini in euro e in dollari non sono confrontati tra loro) presente in
  più listini deve avere lo stesso importo (ConditionRateValueText, confronto numerico se entrambi
  numerici). In SAP il prezzo è uno solo per chiave: il listino caricato per ultimo sovrascrive
  l'altro o va in errore. Segnalata la riga di ogni listino, con gli importi degli altri.
  Solo segnalazione (gravità Warning): nessuna esclusione dall'output.
  Un esito per riga; object_key = SalesOrganization|DistributionChannel|Material.
  Saltato se sono caricati meno di due listini.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, price_check_sql, table_exists, q, PRICE_TABLES, \
    PRICE_MATERIAL, PRICE_VKORG, PRICE_VTWEG, PRICE_AMOUNT, PRICE_TYPE, PRICE_CURRENCY

IS_NUM = "{a} ~ '^-?[0-9]+(\\.[0-9]+)?$'"
DIFFERENT = (f"CASE WHEN {IS_NUM.format(a='p.amount')} AND {IS_NUM.format(a='x.amount')} "
             "THEN p.amount::numeric <> x.amount::numeric ELSE p.amount <> x.amount END")


def build_sql(cur):
    tables = [t for t in PRICE_TABLES if table_exists(cur, "raw", t)]
    if len(tables) < 2:
        print("[CK545] meno di due listini caricati — controllo non eseguito")
        return None
    cols = {"ctype": PRICE_TYPE, "vkorg": PRICE_VKORG, "vtweg": PRICE_VTWEG, "matnr": PRICE_MATERIAL,
            "amount": PRICE_AMOUNT, "curr": PRICE_CURRENCY}
    allp = "\n             UNION ALL ".join(
        f"SELECT '{t}' AS tbl, " + ", ".join(f'COALESCE(TRIM(o."{c}"), \'\') AS {a}' for a, c in cols.items())
        + f" FROM raw.{q(t)} o" for t in tables)
    select = f"""
, allp AS ({allp}),
  diff AS (SELECT x.object_key, string_agg(DISTINCT p.tbl || ' [' || p.amount || ']', ', ') AS elenco
           FROM x
           JOIN allp p ON p.tbl <> '{{table}}' AND p.ctype = x.ctype AND p.vkorg = x.vkorg
                      AND p.vtweg = x.vtweg AND p.matnr = x.matnr
                      AND p.curr = x.curr
           WHERE {DIFFERENT}
           GROUP BY x.object_key)
SELECT '{{table}}', x.object_key,
       CASE WHEN d.object_key IS NOT NULL
            THEN 'Materiale [' || x.matnr || '], area vendite ' || x.vkorg || '/' || x.vtweg || ': prezzo '
                 || x.ctype || ' [' || x.amount || ' ' || x.curr || '] diverso negli altri listini: ' || d.elenco
       END,
       x."_source",
       'Prezzo senza differenze con gli altri listini'
FROM x
LEFT JOIN diff d ON d.object_key = x.object_key"""
    return price_check_sql(cur, select)


if __name__ == "__main__":
    run_query_check(
        check_id="CK545",
        sql=build_sql,
        required=[],
        category="PRICE",
    )
