""" @bruin
name: stg.ck566_so_consegna_passata
type: python
depends:
  - stg.clean_check_results
description: >
  CK566 — EXISTENCE: Ordini di vendita, schedulazioni (S_VBEP): la data di consegna ETDAT deve essere una
  data valida (AAAAMMGG) non precedente alla data del run. Un esito per schedulazione;
  object_key = VBELN/POSNR/ETENR. Solo segnalazione, senza esclusione dall'output.
@bruin """

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from ck_query_lib import run_query_check

SQL = """
SELECT 'S_VBEP', TRIM(x."VBELN(k/*)") || '/' || TRIM(x."POSNR(k/*)") || '/' || TRIM(x."ETENR(k/*)"),
       CASE WHEN d.etdat IS NULL THEN 'Data di consegna ETDAT [' || t.v || '] vuota o non valida'
            WHEN d.etdat < CURRENT_DATE
                 THEN 'Data di consegna ETDAT [' || TO_CHAR(d.etdat, 'DD/MM/YYYY') || '] già passata' END,
       x."_source"
FROM raw."S_VBEP" x
CROSS JOIN LATERAL (SELECT COALESCE(TRIM(x."ETDAT"), '') AS v) t
CROSS JOIN LATERAL (
    -- Validazione prima della conversione: TO_DATE va in errore su mese o giorno fuori intervallo
    SELECT CASE WHEN t.v ~ '^[1-9][0-9]{3}(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])$' THEN
               CASE WHEN SUBSTR(t.v, 7, 2)::int <= EXTRACT(DAY FROM
                         MAKE_DATE(SUBSTR(t.v, 1, 4)::int, SUBSTR(t.v, 5, 2)::int, 1) + INTERVAL '1 month - 1 day')
                    THEN TO_DATE(t.v, 'YYYYMMDD') END
           END AS etdat
) d
"""

if __name__ == "__main__":
    run_query_check(
        check_id="CK566",
        sql=SQL,
        required=[("raw", "S_VBEP")],
        category="SO",
    )
