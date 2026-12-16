""" @bruin
name: stg.ck564_so_area_vendite_materiale
type: python
depends:
  - stg.clean_check_results
description: >
  CK564 — SAP_REF: Ordini di vendita, posizioni (S_VBAP): il materiale deve avere in SAP l'area vendite
  dell'ordine (VKORG e VTWEG della testata S_VBAK), cioè essere in ref.SAP_EXPORT_MVKE. Solo per i
  materiali presenti in SAP_EXPORT_MARC (quelli assenti sono segnalati da CK563).
  Un esito per posizione; object_key = VBELN/POSNR. Saltato se SAP_EXPORT_MVKE è vuota.
  Esclusione dall'output (prd.export_ordini_vendita_zip, posizione con prezzo e schedulazione) con il
  flag "Escludi dall'output" del catalogo, attivo di default.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check

SQL = """
WITH v AS (SELECT DISTINCT TRIM("MATNR") AS matnr, TRIM("VKORG") AS vkorg, TRIM("VTWEG") AS vtweg
           FROM ref."SAP_EXPORT_MVKE"),
     aree AS (SELECT matnr, string_agg(vkorg || '/' || vtweg, ', ' ORDER BY vkorg, vtweg) AS elenco
              FROM v GROUP BY matnr),
     k AS (SELECT DISTINCT ON (1) TRIM("VBELN(k/*)") AS vbeln, TRIM("VKORG(*)") AS vkorg, TRIM("VTWEG(*)") AS vtweg
           FROM raw."S_VBAK" ORDER BY 1)
SELECT 'S_VBAP', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."POSNR(k)"),
       CASE WHEN v.matnr IS NULL THEN
            'Materiale [' || m.matnr || ']: area vendite ' || k.vkorg || '/' || k.vtweg || ' non aperta in SAP ('
            || COALESCE('aree aperte in SAP_EXPORT_MVKE: ' || a.elenco, 'nessuna area vendite in SAP_EXPORT_MVKE')
            || ')'
       END,
       x."_source", 'Area vendite aperta per il materiale'
FROM raw."S_VBAP" x
JOIN k ON k.vbeln = TRIM(x."VBELN(k/*)")
JOIN (SELECT DISTINCT TRIM("MATNR") AS matnr FROM ref."SAP_EXPORT_MARC") m ON m.matnr = TRIM(x."MATNR(*)")
LEFT JOIN v ON v.matnr = m.matnr AND v.vkorg = k.vkorg AND v.vtweg = k.vtweg
LEFT JOIN aree a ON a.matnr = m.matnr
WHERE EXISTS (SELECT 1 FROM ref."SAP_EXPORT_MVKE")
"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK564",
        sql=SQL,
        required=[("raw", "S_VBAK"), ("raw", "S_VBAP"), ("ref", "SAP_EXPORT_MARC"), ("ref", "SAP_EXPORT_MVKE")],
        category="SO",
    )
