""" @bruin
name: stg.ck572_origine_riga_duplicata
type: python
depends:
  - stg.clean_check_results
  - ingestion.ingest_zip_to_raw
description: >
  CK572 — DUPLICATE: Origine preferenziale (ORIGINE_MERCI): un solo record per info record acquisti (fornitore
  e materiale). Con più righe si usa la prima nell'ordine YES, NO, DDT; le altre sono segnalate
  e non vanno nell'Excel (un info record si aggiorna una volta sola). Solo Warning.
  Solo righe con ORIGINE_UE = YES, NO o DDT; object_key = COD_FORN/CODMAT. Saltato se il file o SAP_EXPORT_EINA mancano.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import ORIGIN_REQUIRED, origin_check_sql, run_query_check

def build_sql(cur):
    return origin_check_sql(
        cur,
        """CASE WHEN x.n_dup > 1 THEN 'Riga ripetuta per l''info record ' || x.infnr || ' (origine ' || x.origine
                || ', paese ' || x.paese || '): non usata, vale la riga con precedenza YES, NO, DDT' END""",
        where="x.infnr IS NOT NULL")


if __name__ == "__main__":
    run_query_check(
        check_id="CK572",
        sql=build_sql,
        required=ORIGIN_REQUIRED,
        category="PIR",
    )
