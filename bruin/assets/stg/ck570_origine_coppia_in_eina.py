""" @bruin
name: stg.ck570_origine_coppia_in_eina
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK570 — SAP_REF: Origine preferenziale (ORIGINE_MERCI): la coppia fornitore (BP SAP) e materiale deve
  avere un info record acquisti non cancellato in ref.SAP_EXPORT_EINA. Controllate solo le righe che
  superano CK568 e CK569, per non segnalare due volte lo stesso problema.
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
        """CASE WHEN x.infnr IS NULL THEN 'Nessun info record acquisti in SAP_EXPORT_EINA per il fornitore ['
                || x.cod_forn || '] (BP SAP ' || x.bp || ') e il materiale [' || x.codmat || ']' END""",
        "'Info record ' || x.infnr",
        where="x.bp IS NOT NULL AND x.mat_ok")


if __name__ == "__main__":
    run_query_check(
        check_id="CK570",
        sql=build_sql,
        required=ORIGIN_REQUIRED,
        category="PIR",
    )
