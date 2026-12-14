""" @bruin
name: stg.ck547_sconti_valore_diverso
type: python
depends:
  - stg.clean_check_results
description: >
  CK547 — CROSS_TABLE: Sconti cliente (ZSPT_BO, ZSPT_FA: tabelle in ck_query_lib.DISCOUNT_TABLES): lo
  stesso sconto (ConditionType + SalesOrganization + DistributionChannel + ShipToParty + Customer)
  presente in più file deve avere lo stesso valore (confronto numerico se entrambi numerici). In SAP
  lo sconto è uno solo per chiave: il file caricato per ultimo sovrascrive l'altro o va in errore.
  Segnalata la riga di ogni file, con i valori degli altri.
  Solo segnalazione (gravità Warning): nessuna esclusione dall'output.
  Un esito per riga; object_key = SalesOrganization|DistributionChannel|ShipToParty|Customer.
  Saltato se sono caricati meno di due file.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, discount_check_sql, discount_tables, discount_rows_sql

IS_NUM = "{a} ~ '^-?[0-9]+(\\.[0-9]+)?$'"
DIFFERENT = (f"CASE WHEN {IS_NUM.format(a='p.amount')} AND {IS_NUM.format(a='x.amount')} "
             "THEN p.amount::numeric <> x.amount::numeric ELSE p.amount <> x.amount END")


def build_sql(cur):
    tables = discount_tables(cur)
    if len(tables) < 2:
        print("[CK547] meno di due file di sconti caricati — controllo non eseguito")
        return None
    allp = "\n             UNION ALL ".join(
        f"SELECT '{t}' AS tbl, o.* FROM ({discount_rows_sql(cur, t)}) o" for t in tables)
    select = f"""
, allp AS ({allp}),
  diff AS (SELECT x.object_key, string_agg(DISTINCT p.tbl || ' [' || p.amount || ']', ', ') AS elenco
           FROM x
           JOIN allp p ON p.tbl <> '{{table}}' AND p.ctype = x.ctype AND p.object_key = x.object_key
           WHERE {DIFFERENT}
           GROUP BY x.object_key)
SELECT '{{table}}', x.object_key,
       CASE WHEN d.object_key IS NOT NULL
            THEN 'Cliente [' || CASE WHEN x.customer <> '' THEN x.customer ELSE x.shipto END
                 || '], area vendite ' || x.vkorg || '/' || x.vtweg || ': sconto ' || x.ctype
                 || ' [' || x.amount || '] diverso negli altri file: ' || d.elenco
       END,
       x."_source",
       'Sconto senza differenze con gli altri file'
FROM x
LEFT JOIN diff d ON d.object_key = x.object_key"""
    return discount_check_sql(cur, select)


if __name__ == "__main__":
    run_query_check(
        check_id="CK547",
        sql=build_sql,
        required=[],
        category="PRICE",
    )
