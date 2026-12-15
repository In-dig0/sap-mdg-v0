""" @bruin
name: stg.ck542_listini_area_vendite_materiale
type: python
depends:
  - stg.clean_check_results
description: >
  CK542 — CROSS_SOURCE: Listini di vendita (ZPLT_BO, ZPLT_FA in euro e ZPLT_BO_USD,
  ZPLT_FA_USD in dollari: tabelle in ck_query_lib.PRICE_TABLES):
  l'area vendite del prezzo (SalesOrganization + DistributionChannel) deve essere aperta per il
  materiale in SAP, cioè presente in ref.SAP_EXPORT_MVKE (MATNR + VKORG + VTWEG).
  Controllate solo le righe con materiale presente in SAP_EXPORT_MARA (gli altri sono segnalati
  da CK541). Confronto senza spazi iniziali e finali; il messaggio elenca le aree aperte.
  Con l'esclusione dall'output attiva nel catalogo (default: attivata) la riga non è esportata
  (prd.export_listini_zip, discarded/<tabella>_discarded.xlsx).
  Un esito per riga; object_key = SalesOrganization|DistributionChannel|Material.
  Saltato se SAP_EXPORT_MARA o SAP_EXPORT_MVKE non sono caricate, se SAP_EXPORT_MVKE è vuota o se
  nessun listino è caricato.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, price_check_sql

SELECT = """
, mvke AS (SELECT DISTINCT TRIM("MATNR") AS matnr, TRIM("VKORG") AS vkorg, TRIM("VTWEG") AS vtweg
           FROM ref."SAP_EXPORT_MVKE"),
  areas AS (SELECT matnr, string_agg(vkorg || '/' || vtweg, ', ' ORDER BY vkorg, vtweg) AS elenco
            FROM mvke GROUP BY matnr)
SELECT '{table}', x.object_key,
       CASE WHEN m.matnr IS NULL
            THEN 'Materiale [' || x.matnr || ']: area vendite ' || x.vkorg || '/' || x.vtweg
                 || ' non aperta in SAP (SAP_EXPORT_MVKE)'
                 || COALESCE(' — aree aperte: ' || a.elenco, ' — nessuna area vendite aperta')
       END,
       x."_source",
       'Area vendite ' || x.vkorg || '/' || x.vtweg || ' aperta in SAP'
FROM x
JOIN (SELECT DISTINCT TRIM("MATNR") AS matnr FROM ref."SAP_EXPORT_MARA") s ON s.matnr = x.matnr
LEFT JOIN areas a ON a.matnr = x.matnr
LEFT JOIN mvke  m ON m.matnr = x.matnr AND m.vkorg = x.vkorg AND m.vtweg = x.vtweg"""


def build_sql(cur):
    cur.execute('SELECT EXISTS (SELECT 1 FROM ref."SAP_EXPORT_MVKE")')
    if not cur.fetchone()[0]:
        print("[CK542] ref.SAP_EXPORT_MVKE vuota — controllo non eseguito")
        return None
    # SELECT inizia con ", mvke AS ...": le CTE si accodano a quella x della query di ogni listino
    return price_check_sql(cur, SELECT)


if __name__ == "__main__":
    run_query_check(
        check_id="CK542",
        sql=build_sql,
        required=[("ref", "SAP_EXPORT_MARA"), ("ref", "SAP_EXPORT_MVKE")],
        category="PRICE",
    )
