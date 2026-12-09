""" @bruin
name: stg.ck540_clasmat_cliente_in_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK540 — SAP_REF: Classificazione materiali (flusso DM02A_MM-Clasmat), file S_CLF_MAT_AUSP_CHAR:
  il codice cliente della caratteristica TG_CODCLIENTE (VALUE_CHAR) deve essere valorizzato e
  trascodificabile nel BP SAP, cioè presente in ref.SAP_EXPORT_BUT000 come BU_SORT2 di un solo BP
  (confronto senza spazi iniziali e finali). La riga che non lo supera non è esportata
  (prd.export_clasmat_zip, discarded/S_CLF_MAT_AUSP_CHAR_discarded.xlsx); con l'opzione del run
  "Codice BP originale" è esportata con il codice del file, se valorizzato.
  Un esito per ogni riga TG_CODCLIENTE; object_key = valori delle colonne chiave separati da '|'.
  Saltato se SAP_EXPORT_BUT000 non è caricata.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, table_exists, clasmat_object_key

TABLE = "S_CLF_MAT_AUSP_CHAR"
CUST_CHAR = "TG_CODCLIENTE"


def build_sql(cur):
    if not table_exists(cur, "raw", TABLE):
        return None
    return f"""
WITH b AS (SELECT TRIM("BU_SORT2") AS s2, COUNT(DISTINCT TRIM("PARTNER")) AS n
           FROM ref."SAP_EXPORT_BUT000"
           WHERE COALESCE(TRIM("BU_SORT2"), '') <> '' GROUP BY 1)
SELECT '{TABLE}', {clasmat_object_key(TABLE)},
       CASE
         WHEN COALESCE(TRIM(x."VALUE_CHAR"), '') = '' THEN
              'Materiale [' || TRIM(x."PRODUCT(k/*)") || ']: caratteristica {CUST_CHAR} senza codice cliente'
              || ': la riga non sarà esportata'
         WHEN b.s2 IS NULL THEN
              'Materiale [' || TRIM(x."PRODUCT(k/*)") || ']: cliente [' || TRIM(x."VALUE_CHAR")
              || '] di {CUST_CHAR} non trovato in SAP (nessun BP con BU_SORT2 = codice cliente in '
              || 'SAP_EXPORT_BUT000): la riga non sarà esportata'
         WHEN b.n > 1 THEN
              'Materiale [' || TRIM(x."PRODUCT(k/*)") || ']: cliente [' || TRIM(x."VALUE_CHAR")
              || '] di {CUST_CHAR} associato a ' || b.n || ' BP SAP (BU_SORT2 in SAP_EXPORT_BUT000)'
              || ': la riga non sarà esportata'
       END,
       x."_source"
FROM raw."{TABLE}" x
LEFT JOIN b ON b.s2 = TRIM(x."VALUE_CHAR")
WHERE TRIM(x."CHARACT(k/*)") = '{CUST_CHAR}'"""


if __name__ == "__main__":
    run_query_check(
        check_id="CK540",
        sql=build_sql,
        required=[("ref", "SAP_EXPORT_BUT000")],
        category="CLF",
    )
