""" @bruin
name: stg.ck556_zppc_area_vendite_materiale
type: python
depends:
  - stg.clean_check_results
description: >
  CK556 — SAP_REF: Prezzi cliente / materiale ZPPC (ZPPC_BO, ZPPC_FA: tabelle in ck_query_lib.PPC_TABLES):
  il materiale deve avere in SAP l'area vendite della condizione, cioè essere in ref.SAP_EXPORT_MVKE con
  MATNR + VKORG + VTWEG uguali a Material + SalesOrganization + DistributionChannel. Solo per i materiali
  presenti in SAP_EXPORT_MARA (quelli assenti sono segnalati da CK555); il messaggio indica le aree aperte.
  Esclusione dall'output (prd.export_prezzi_cliente_zip, condizione intera con gli scaglioni) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
  Un esito per condizione (riga di testata); object_key come CK554.
  Saltato se SAP_EXPORT_MVKE non è caricata o è vuota.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, ppc_check_sql, ppc_who, table_exists

WHO = ppc_who("x")
SELECT = f"""
, v AS (SELECT DISTINCT TRIM("MATNR") AS matnr, TRIM("VKORG") AS vkorg, TRIM("VTWEG") AS vtweg
        FROM ref."SAP_EXPORT_MVKE"),
  aree AS (SELECT matnr, string_agg(vkorg || '/' || vtweg, ', ' ORDER BY vkorg, vtweg) AS elenco
           FROM v GROUP BY matnr)
SELECT '{{table}}', x.object_key,
       CASE WHEN v.matnr IS NULL THEN
            {WHO} || ': area vendite non aperta per il materiale in SAP ('
            || COALESCE('aree aperte in SAP_EXPORT_MVKE: ' || a.elenco, 'nessuna area vendite in SAP_EXPORT_MVKE')
            || ')'
       END,
       x."_source",
       'Area vendite aperta per il materiale'
FROM x
JOIN (SELECT DISTINCT TRIM("MATNR") AS matnr FROM ref."SAP_EXPORT_MARA") m ON m.matnr = x.matnr
LEFT JOIN v ON v.matnr = x.matnr AND v.vkorg = x.vkorg AND v.vtweg = x.vtweg
LEFT JOIN aree a ON a.matnr = x.matnr"""


def build_sql(cur):
    cur.execute('SELECT EXISTS (SELECT 1 FROM ref."SAP_EXPORT_MVKE")')
    if not cur.fetchone()[0]:
        print("[CK556] SAP_EXPORT_MVKE vuota — controllo non eseguito")
        return None
    if not table_exists(cur, "ref", "SAP_EXPORT_MARA"):
        print("[CK556] SAP_EXPORT_MARA non caricata — controllo non eseguito")
        return None
    return ppc_check_sql(cur, SELECT)


if __name__ == "__main__":
    run_query_check(
        check_id="CK556",
        sql=build_sql,
        required=[("ref", "SAP_EXPORT_MVKE")],
        category="PRICE",
    )
