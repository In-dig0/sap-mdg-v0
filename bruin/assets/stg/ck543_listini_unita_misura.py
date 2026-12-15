""" @bruin
name: stg.ck543_listini_unita_misura
type: python
depends:
  - stg.clean_check_results
description: >
  CK543 — CROSS_SOURCE: Listini di vendita (ZPLT_BO, ZPLT_FA in euro e ZPLT_BO_USD,
  ZPLT_FA_USD in dollari: tabelle in ck_query_lib.PRICE_TABLES):
  l'unità di misura del prezzo (ConditionQuantityUnit) deve essere valorizzata e uguale all'unità
  base del materiale in SAP (ref.SAP_EXPORT_MARA.MEINS). SAP esporta il codice interno, i file di
  caricamento usano quello esterno: ST = PZ, L = LT (ck_query_lib.UNIT_EXTERNAL), le altre unità
  hanno lo stesso codice. Controllate solo le righe con materiale presente in SAP_EXPORT_MARA (gli
  altri sono segnalati da CK541). Confronto senza spazi iniziali e finali.
  Con l'esclusione dall'output attiva nel catalogo (default: attivata) la riga non è esportata
  (prd.export_listini_zip, discarded/<tabella>_discarded.xlsx).
  Un esito per riga; object_key = SalesOrganization|DistributionChannel|Material.
  Saltato se SAP_EXPORT_MARA non è caricata o se nessun listino è caricato.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, price_check_sql, UNIT_EXTERNAL

EXTERNAL = "CASE TRIM(\"MEINS\") " + " ".join(f"WHEN '{i}' THEN '{e}'" for i, e in UNIT_EXTERNAL.items()) \
           + " ELSE COALESCE(TRIM(\"MEINS\"), '') END"

SELECT = f"""
SELECT '{{table}}', x.object_key,
       CASE WHEN x.unit = '' THEN 'Materiale [' || x.matnr || ']: unità di misura del prezzo vuota'
            WHEN x.unit <> m.meins
            THEN 'Materiale [' || x.matnr || ']: unità di misura del prezzo [' || x.unit
                 || '] diversa dall''unità base in SAP [' || m.meins || '] (SAP_EXPORT_MARA.MEINS)'
       END,
       x."_source",
       'Unità di misura [' || x.unit || '] uguale all''unità base in SAP'
FROM x
JOIN (SELECT DISTINCT ON (TRIM("MATNR")) TRIM("MATNR") AS matnr, {EXTERNAL} AS meins
      FROM ref."SAP_EXPORT_MARA" ORDER BY TRIM("MATNR")) m ON m.matnr = x.matnr"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK543",
        sql=lambda cur: price_check_sql(cur, SELECT),
        required=[("ref", "SAP_EXPORT_MARA")],
        category="PRICE",
    )
