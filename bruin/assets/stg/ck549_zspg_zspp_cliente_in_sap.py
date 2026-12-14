""" @bruin
name: stg.ck549_zspg_zspp_cliente_in_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK549 — SAP_REF: Sconti ZSPG (cliente / gruppo prezzi materiale) e ZSPP (cliente / materiale)
  (ZSPG_ZSPP_BO, ZSPG_ZSPP_FA: tabelle in ck_query_lib.COND_TABLES): il conto cliente (Customer) o il
  destinatario merci (ShipToParty) deve essere valorizzato e trascodificabile nel BP SAP, cioè presente
  in ref.SAP_EXPORT_BUT000 come BU_SORT2 di un solo BP (confronto senza spazi iniziali e finali).
  Esclusione dall'output (prd.export_sconti_zspg_zspp_zip, condizione intera con gli scaglioni) con il
  flag "Escludi dall'output" del catalogo, attivo di default; senza esclusione la riga è esportata con
  il codice del file.
  Un esito per condizione (riga di testata); object_key = ConditionType|SalesOrganization|
  DistributionChannel|ShipToParty|Customer|MaterialPricingGroup|Material.
  Saltato se SAP_EXPORT_BUT000 non è caricata.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, cond_check_sql, cond_who

WHO = cond_who("x")
SELECT = f"""
, b AS (SELECT TRIM("BU_SORT2") AS s2, COUNT(DISTINCT TRIM("PARTNER")) AS n
        FROM ref."SAP_EXPORT_BUT000"
        WHERE COALESCE(TRIM("BU_SORT2"), '') <> '' GROUP BY 1)
SELECT '{{table}}', x.object_key,
       CASE
         WHEN x.shipto = '' AND x.customer = '' THEN
              x.ctype || ' area vendite ' || x.vkorg || '/' || x.vtweg
              || ': conto cliente (Customer) e destinatario merci (ShipToParty) vuoti'
         WHEN b.s2 IS NULL THEN
              {WHO} || ': codice non trovato in SAP (nessun BP con BU_SORT2 = codice in SAP_EXPORT_BUT000)'
         WHEN b.n > 1 THEN
              {WHO} || ': codice associato a ' || b.n || ' BP SAP (BU_SORT2 in SAP_EXPORT_BUT000)'
       END,
       x."_source",
       'Cliente trascodificato nel BP SAP'
FROM x
LEFT JOIN b ON b.s2 = CASE WHEN x.customer <> '' THEN x.customer ELSE x.shipto END"""


def build_sql(cur):
    return cond_check_sql(cur, SELECT)


if __name__ == "__main__":
    run_query_check(
        check_id="CK549",
        sql=build_sql,
        required=[("ref", "SAP_EXPORT_BUT000")],
        category="PRICE",
    )
