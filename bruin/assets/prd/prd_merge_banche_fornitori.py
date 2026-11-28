""" @bruin
name: prd.merge_banche_fornitori
type: python
description: >
  Merge raw → prd."S_SUPP_BANK#ZBP_AppoggioBanca" e, con le stesse regole, delle banche
  dei clienti estesi a fornitori (flusso DM06-05a, se caricato) →
  prd."S_SUPP_BANK#ZBP_AddAppoggioBanca".
  - Correzioni dell'amministratore in stg."S_SUPP_BANK#ZBP_AppoggioBanca_STG" e
    stg."S_SUPPL_BANK#ZBP_AddAppoggioBanca_STG" (pagina Modifica Tabelle, stesse
    colonne del file ERP corrette direttamente): le righe STG di un fornitore (LIFNR) sostituiscono
    tutte le sue coordinate dell'ERP; _status = 'DELETED' esclude la riga. I filtri sotto
    lavorano sui valori corretti.
  - _source e _loaded_at da raw
  - _status esclusa
  - Filtro CK047: se BANKS(k/*)='IT' e BANKL(k) non è presente in
    ref."SAP_EXPORT_BNKA_IT" (campo BANKL, banca non cancellata), il record viene escluso
    dall'estrazione e tracciato nel log.
  - Filtro CK055: per BANKS<>'IT' la chiave banca è determinata da stg.fn_banca_estera
    (BANKL esatto, poi codice banca dall'IBAN, poi SWIFT indicato dall'ERP in BKREF)
    su ref."SAP_EXPORT_BNKA_UE": la chiave ricavata viene scritta in BANKL(k) e BKREF
    viene svuotato; se non determinabile il record viene escluso e tracciato nel log.
  - Filtro CK214: se BANKL è valorizzato ma BANKN o IBAN mancano, la coordinata
    bancaria è incompleta: il record viene escluso e tracciato nel log.
  Strategia: DROP + CREATE ad ogni run (full refresh).
depends:
  - stg.detect_new_records
  - setup.fn_banca_estera
@bruin """

import logging
import sys
import os
sys.path.insert(0, os.path.dirname(__file__))
from prd_merge_lib import get_connection, ensure_prd_schema, merge_table

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)


# Tabelle delle coordinate bancarie dei fornitori -> tabella STG delle correzioni:
# ZBP (06a) e clienti estesi a fornitori (05a, STG con il nome del file nello ZIP)
BANK_TABLES = {
    "S_SUPP_BANK#ZBP_AppoggioBanca":    "S_SUPP_BANK#ZBP_AppoggioBanca_STG",
    "S_SUPP_BANK#ZBP_AddAppoggioBanca": "S_SUPPL_BANK#ZBP_AddAppoggioBanca_STG",
}


def merge_bank_table(cur, table: str, stg_table: str):
    merge_table(
        cur,
        raw_schema="raw", raw_table=table,
        stg_schema="stg", stg_table=stg_table,
        prd_table=table,
        ck047_filter=True,
        ck047_lifnr_col="LIFNR(k/*)",
        bank_ue_filter=True,
        bank_ue_key_col="LIFNR(k/*)",
        bank_ue_banks_col="BANKS(k/*)",
        bank_ue_check_id="CK055",
        bank_incomplete_filter=True,
        bank_incomplete_check_id="CK214",
        stg_replace_by="LIFNR(k/*)",
    )


def main():
    conn = get_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                ensure_prd_schema(cur)
                for table, stg_table in BANK_TABLES.items():
                    merge_bank_table(cur, table, stg_table)
    finally:
        conn.close()
    log.info("=== prd.merge_banche_fornitori completato ===")


if __name__ == "__main__":
    main()
