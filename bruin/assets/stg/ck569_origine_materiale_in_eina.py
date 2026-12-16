""" @bruin
name: stg.ck569_origine_materiale_in_eina
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK569 — SAP_REF: Origine preferenziale (ORIGINE_MERCI): il materiale CODMAT deve avere almeno un
  info record acquisti non cancellato in ref.SAP_EXPORT_EINA.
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
        """CASE WHEN NOT x.mat_ok THEN 'Materiale [' || x.codmat
                || '] senza info record acquisti in SAP_EXPORT_EINA' END""")


if __name__ == "__main__":
    run_query_check(
        check_id="CK569",
        sql=build_sql,
        required=ORIGIN_REQUIRED,
        category="PIR",
    )
