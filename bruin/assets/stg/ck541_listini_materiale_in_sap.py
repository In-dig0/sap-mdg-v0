""" @bruin
name: stg.ck541_listini_materiale_in_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK541 — CROSS_SOURCE: Listini di vendita (ZPLT_BO, ZPLT_FA in euro e ZPLT_BO_USD,
  ZPLT_FA_USD in dollari: tabelle in ck_query_lib.PRICE_TABLES):
  il materiale (Material) deve essere già migrato in SAP, cioè presente in ref.SAP_EXPORT_MARA
  (MATNR). Confronto senza spazi iniziali e finali.
  Con l'esclusione dall'output attiva nel catalogo (default: attivata) la riga non è esportata
  (prd.export_listini_zip, discarded/<tabella>_discarded.xlsx).
  Un esito per riga; object_key = SalesOrganization|DistributionChannel|Material.
  Saltato se SAP_EXPORT_MARA non è caricata o se nessun listino è caricato.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, price_check_sql

SELECT = """
SELECT '{table}', x.object_key,
       CASE WHEN x.matnr = '' THEN 'Materiale vuoto'
            WHEN m.matnr IS NULL
            THEN 'Materiale [' || x.matnr || '] non presente in SAP (SAP_EXPORT_MARA): la migrazione darebbe errore'
       END,
       x."_source",
       'Materiale [' || x.matnr || '] presente in SAP'
FROM x
LEFT JOIN (SELECT DISTINCT TRIM("MATNR") AS matnr FROM ref."SAP_EXPORT_MARA") m ON m.matnr = x.matnr"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK541",
        sql=lambda cur: price_check_sql(cur, SELECT),
        required=[("ref", "SAP_EXPORT_MARA")],
        category="PRICE",
    )
