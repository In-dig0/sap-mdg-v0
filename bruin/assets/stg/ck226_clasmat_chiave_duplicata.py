""" @bruin
name: stg.ck226_clasmat_chiave_duplicata
type: python
depends:
  - stg.clean_check_results
description: >
  CK226 — EXISTENCE: Classificazione materiali (flusso DM02A_MM-Clasmat): in ognuno dei tre file
  (S_CLF_MAT_KSSK_HEAD, S_CLF_MAT_AUSP_CHAR, S_CLF_MAT_AUSP_NUM) la chiave, cioè le colonne
  marcate (k) del file, deve essere univoca.
  L'ingestione carica solo la prima riga di ogni chiave: le righe con la stessa chiave si leggono
  dal file in ingresso (ZIP del flusso in in_source_pprod). Errore sulla riga caricata in raw;
  con l'esclusione dall'output attiva nel catalogo (default: attivata) la chiave non è esportata
  da quel file (prd.export_clasmat_zip, discarded/<tabella>_discarded.xlsx) finché il file non
  viene corretto. Confronto senza spazi iniziali e finali. Un esito per riga;
  object_key = valori delle colonne chiave separati da '|'.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import (run_query_check, table_exists, clasmat_duplicates, clasmat_object_key,
                          CLASMAT_KEYS, CLASMAT_DUP_TABLE)


def key_label(table):
    return "/".join(c.split("(")[0] for c in CLASMAT_KEYS[table])


def build_sql(cur):
    n = clasmat_duplicates(cur)
    print(f"[CK226] chiavi duplicate nei file in ingresso: {n}")
    parts = []
    for table in CLASMAT_KEYS:
        if not table_exists(cur, "raw", table):
            continue
        key = clasmat_object_key(table)
        parts.append(f"""
SELECT '{table}', {key},
       CASE WHEN d.n IS NOT NULL THEN
            'Chiave duplicata nel file {table}: ' || d.n || ' righe con {key_label(table)} ['
            || d.object_key || ']: lasciare una sola riga'
       END,
       x."_source"
FROM raw."{table}" x
LEFT JOIN {CLASMAT_DUP_TABLE} d ON d.tbl = '{table}' AND d.src = x."_source" AND d.object_key = {key}""")
    return "\nUNION ALL".join(parts) or None


if __name__ == "__main__":
    run_query_check(
        check_id="CK226",
        sql=build_sql,
        required=[],
        category="CLF",
    )
