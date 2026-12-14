""" @bruin
name: stg.ck546_sconti_cliente_in_sap
type: python
depends:
  - stg.clean_check_results
description: >
  CK546 — SAP_REF: Sconti cliente (ZSPT_BO, ZSPT_FA: tabelle in ck_query_lib.DISCOUNT_TABLES): il conto
  cliente (Customer, tabella condizioni 902) o il destinatario merci (ShipToParty, tabella 901) deve
  essere valorizzato e trascodificabile nel BP SAP, cioè presente in ref.SAP_EXPORT_BUT000 come
  BU_SORT2 di un solo BP (confronto senza spazi iniziali e finali); se sono valorizzati entrambi,
  entrambi. La riga che non lo supera non è esportata (prd.export_sconti_zip,
  discarded/<tabella>_discarded.xlsx); con l'opzione del run "Codice BP originale" è esportata con il
  codice del file, se valorizzato.
  Un esito per riga; object_key = SalesOrganization|DistributionChannel|ShipToParty|Customer.
  Saltato se SAP_EXPORT_BUT000 non è caricata.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check, discount_check_sql, DISCOUNT_PARTNERS

ALIAS = {"ShipToParty": "shipto", "Customer": "customer"}
END = ": la riga non sarà esportata'"


def partner_cases() -> str:
    cases = []
    for col, desc in DISCOUNT_PARTNERS.items():
        a = ALIAS[col]
        what = f"'Area vendite ' || x.vkorg || '/' || x.vtweg || ': {desc} ({col}) [' || x.{a} || ']"
        cases.append(f"WHEN x.{a} <> '' AND b_{a}.s2 IS NULL THEN {what} non trovato in SAP (nessun BP con "
                     f"BU_SORT2 = codice in SAP_EXPORT_BUT000){END}")
        cases.append(f"WHEN x.{a} <> '' AND b_{a}.n > 1 THEN {what} associato a ' || b_{a}.n || "
                     f"' BP SAP (BU_SORT2 in SAP_EXPORT_BUT000){END}")
    return "\n         ".join(cases)


SELECT = f"""
, b AS (SELECT TRIM("BU_SORT2") AS s2, COUNT(DISTINCT TRIM("PARTNER")) AS n
        FROM ref."SAP_EXPORT_BUT000"
        WHERE COALESCE(TRIM("BU_SORT2"), '') <> '' GROUP BY 1)
SELECT '{{table}}', x.object_key,
       CASE
         WHEN x.shipto = '' AND x.customer = '' THEN
              'Area vendite ' || x.vkorg || '/' || x.vtweg
              || ': conto cliente (Customer) e destinatario merci (ShipToParty) vuoti{END}
         {partner_cases()}
       END,
       x."_source",
       'Cliente trascodificato nel BP SAP'
FROM x
LEFT JOIN b b_shipto   ON b_shipto.s2   = x.shipto
LEFT JOIN b b_customer ON b_customer.s2 = x.customer"""


def build_sql(cur):
    return discount_check_sql(cur, SELECT)


if __name__ == "__main__":
    run_query_check(
        check_id="CK546",
        sql=build_sql,
        required=[("ref", "SAP_EXPORT_BUT000")],
        category="PRICE",
    )
