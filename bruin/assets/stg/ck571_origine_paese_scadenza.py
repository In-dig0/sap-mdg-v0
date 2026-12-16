""" @bruin
name: stg.ck571_origine_paese_scadenza
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK571 — SAP_REF: Origine preferenziale (ORIGINE_MERCI): PAESE_DI_ORIGNE deve essere un codice paese SAP
  (LAND1 di ref.SAP_EXPORT_T005S; DDT ammesso) e SCADENZA_VALIDITA' una data valida (es. 31-dic-27).
  Solo Warning, senza esclusione: nell'Excel il campo non valido resta vuoto.
  Solo righe con ORIGINE_UE = YES, NO o DDT; object_key = COD_FORN/CODMAT. Saltato se il file o SAP_EXPORT_EINA mancano.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import ORIGIN_REQUIRED, origin_check_sql, run_query_check

def build_sql(cur):
    return origin_check_sql(
        cur,
        """NULLIF(CONCAT_WS('; ',
               CASE WHEN x.paese <> 'DDT' AND NOT x.paese_ok THEN 'Paese di origine [' || x.paese
                    || '] non è un codice paese SAP (SAP_EXPORT_T005S): URZLA e URZZT lasciati vuoti' END,
               CASE WHEN x.data_ok IS NULL THEN 'Scadenza validità [' || x.scadenza
                    || '] vuota o non valida: URZDT lasciato vuoto' END), '')""")


if __name__ == "__main__":
    run_query_check(
        check_id="CK571",
        sql=build_sql,
        required=ORIGIN_REQUIRED,
        category="PIR",
    )
