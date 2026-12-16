""" @bruin
name: stg.ck568_origine_fornitore_in_sap
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK568 — SAP_REF: Origine preferenziale (ORIGINE_MERCI): il fornitore COD_FORN deve avere un BP in
  ref.SAP_EXPORT_BUT000 (gruppi ZBP e ZIC), tramite BU_SORT1 o, per i fornitori 05a, REF_KUNNR e BU_SORT2.
  Solo righe con ORIGINE_UE = YES, NO o DDT; object_key = COD_FORN/CODMAT. Saltato se il file o SAP_EXPORT_EINA mancano.
  Esclusione dall'output (prd.export_origine_inforecord_xlsx) con il flag "Escludi dall'output", attivo di default.
  Anche a flag spento la riga resta fuori dall'Excel: senza il numero di info record non è aggiornabile.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import ORIGIN_REQUIRED, origin_check_sql, run_query_check

def build_sql(cur):
    return origin_check_sql(
        cur,
        """CASE WHEN x.bp IS NULL THEN 'Fornitore [' || x.cod_forn
                || '] senza codice SAP (BP ZBP o ZIC) in SAP_EXPORT_BUT000' END""",
        "'Fornitore trascodificato nel BP SAP ' || COALESCE(LTRIM(x.lifnr, '0'), x.bp)")


if __name__ == "__main__":
    run_query_check(
        check_id="CK568",
        sql=build_sql,
        required=ORIGIN_REQUIRED,
        category="PIR",
    )
