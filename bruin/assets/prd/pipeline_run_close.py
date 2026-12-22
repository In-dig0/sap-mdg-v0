""" @bruin
name: prd.pipeline_run_close
type: python
depends:
  - stg.ck001_supplier_country
  - stg.ck002_supplier_country_region
  - stg.ck003_customer_country
  - stg.ck004_customer_country_region
  - stg.ck201_supplier_piva
  - stg.ck203_customer_piva
  - stg.ck207_bp_taxnum_duplicati_cross
  - stg.ck213_customer_bank_conto_iban
  - stg.ck214_supplier_bank_conto_iban
  - stg.ck215_customer_ragione_sociale
  - stg.ck216_supplier_ragione_sociale
  - stg.ck217_zdm_ragione_sociale
  - stg.ck218_customer_incoterm
  - stg.ck219_zdm_incoterm
  - stg.ck220_customer_taxnum_vuoto
  - stg.ck221_stg_street_lunghezza
  - stg.ck055_supplier_bankl_banche_ue
  - stg.ck056_customer_bankl_banche_ue
  - stg.ck057_customer_kvgr5_tvv5
  - stg.ck058_zdm_kvgr5_tvv5
  - stg.ck059_customer_kdgrp_t151
  - stg.ck060_po_ekgrp_t024
  - stg.ck061_po_zterm_t052
  - stg.ck062_po_lifnr_but000
  - stg.ck063_bp_vbund_t880
  - stg.ck222_po_incoterm
  - stg.ck223_po_item_quantita_prezzo
  - stg.ck224_po_consegna_passata
  - stg.ck225_po_quantita_schedulazioni
  - stg.ck226_clasmat_chiave_duplicata
  - stg.ck415_po_orphans
  - stg.ck416_customer_vbund_akont
  - stg.ck417_supplier_vbund_akont
  - stg.ck418_fornitori_cli_banca_cliente
  - stg.ck419_fornitori_cli_codici_fiscali_cliente
  - stg.ck420_supplier_partner_lifn2_sap
  - stg.ck520_po_materiale_marc
  - stg.ck521_po_unita_misura
  - stg.ck522_po_materiale_stato
  - stg.ck523_po_materiale_descr_lingua
  - stg.ck524_po_fornitore_anagrafica
  - stg.ck525_materiale_in_sap_marc
  - stg.ck527_bom_materiale_in_sap_marc
  - stg.ck528_inforecord_materiale_in_sap_marc
  - stg.ck529_po_materiale_in_sap_marc
  - stg.ck530_cicli_materiale_in_sap_marc
  - stg.ck531_custmat_materiale_in_sap_marc
  - stg.ck532_custmat_area_vendite_cliente
  - stg.ck533_custmat_area_vendite_materiale
  - stg.ck534_custmat_cliente_in_sap
  - stg.ck535_custmat_chiave_duplicata
  - stg.ck536_po_kostl_trasco_cdc
  - stg.ck537_cicli_centro_lavoro_crhd
  - stg.ck538_contratti_materiale_stato_sap
  - stg.ck539_clasmat_materiale_in_sap_marc
  - stg.ck540_clasmat_cliente_in_sap
  - stg.ck541_listini_materiale_in_sap
  - stg.ck542_listini_area_vendite_materiale
  - stg.ck543_listini_unita_misura
  - stg.ck544_listini_importo
  - stg.ck545_listini_prezzo_diverso
  - stg.ck546_sconti_cliente_in_sap
  - stg.ck547_sconti_valore_diverso
  - stg.ck548_sconti_segno
  - stg.ck549_zspg_zspp_cliente_in_sap
  - stg.ck550_zspp_area_vendite_materiale
  - stg.ck551_zspg_gruppo_prezzi
  - stg.ck552_zspg_zspp_sconto_positivo
  - stg.ck553_zspg_zspp_valore_diverso
  - stg.ck554_zppc_cliente_in_sap
  - stg.ck555_zppc_materiale_in_sap
  - stg.ck556_zppc_area_vendite_materiale
  - stg.ck557_zppc_prezzo
  - stg.ck558_zppc_scaglione_zero
  - stg.ck559_zppc_prezzo_diverso
  - stg.ck560_so_orphans
  - stg.ck561_so_cliente_in_sap
  - stg.ck562_so_vettore_in_sap
  - stg.ck563_so_materiale_in_sap
  - stg.ck564_so_area_vendite_materiale
  - stg.ck565_so_materiale_stato_sap
  - stg.ck566_so_consegna_passata
  - stg.ck567_so_prezzo_quantita
  - stg.ck568_origine_fornitore_in_sap
  - stg.ck569_origine_materiale_in_eina
  - stg.ck570_origine_coppia_in_eina
  - stg.ck571_origine_paese_scadenza
  - stg.ck572_origine_riga_duplicata
  - stg.ck573_stock_ubicazione_in_sap
  - stg.ck574_stock_partita_non_gestita
  - stg.ck575_stock_partita_mancante
  - stg.ck576_stock_logico_materiale_in_marc
  - stg.ck577_stock_logico_partita_non_gestita
  - stg.ck578_stock_logico_fornitore_in_sap
  - stg.ck579_stock_logico_partita_mancante
  - stg.ck580_stock_materiale_in_marc
  - stg.ck581_materiali_descrizione_lunghezza
  - stg.ck582_so_zterm_t052
  - stg.ck583_so_committente_zdm
  - stg.ck526_inforecord_lifnr_sap
  - stg.ck421_inforecord_scales_cond
  - stg.ck422_customer_partner_riferimento
  - stg.ck423_customer_partner_fornitore_sap
  - stg.ck424_fornitori_cli_cliente_sap
  - stg.ck425_customer_add_cliente_sap
  - stg.ck426_customer_add_solo_dm
  - stg.ck401_zbp_vettori_orphans
  - stg.ck402_zbp_fornitori_orphans
  - stg.ck403_zdm_clienti_orphans
  - stg.ck404_zbp_clienti_orphans
  - stg.ck409_supplier_gen_without_children
  - stg.ck410_customer_gen_without_children
  - stg.ck411_zdm_partner_we
  - stg.ck412_zdm_ruoli
  - stg.ck413_customer_ruoli
  - stg.ck427_zdm_fornitori_ruoli
  - stg.ck428_bom_item_componente_duplicato
  - stg.ck414_customer_partner_we_sap
  - stg.ck516_inforecord_aplfz_plifz
  - stg.ck518_add_interlocutore_cli_customer
  - stg.ck519_gestione_credito_customer
  - stg.ck802_customer_vat_vies_summary
  - stg.ck804_supplier_vat_vies_summary
  - prd.reconcile_zip
  - prd.export_gruppo_prodotti_xlsx
  - prd.export_clienti_vendite_xlsx
  - prd.export_fornitori_conto_lavoro_xlsx
  - prd.export_origine_inforecord_xlsx
  - prd.export_check_discards
description: >
  Chiude il record in stg.pipeline_runs al termine del run.
  Legge il run_id dal file semaforo /tmp/mdg_run_id.txt.
  Fallback: legge l'ultimo run attivo dal DB.
@bruin """

import os
import sys
import psycopg2
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG  # noqa: E402

SEMAPHORE_PATH = "/tmp/mdg_run_id.txt"

def main():
    if os.path.exists(SEMAPHORE_PATH):
        with open(SEMAPHORE_PATH) as f:
            run_id = int(f.read().strip())
    else:
        conn_tmp = psycopg2.connect(**DB_CONFIG)
        try:
            with conn_tmp.cursor() as cur:
                cur.execute("""
                    SELECT run_id FROM stg.pipeline_runs
                    WHERE status = 'running'
                    ORDER BY started_at DESC LIMIT 1
                """)
                row = cur.fetchone()
                if not row:
                    raise RuntimeError("Nessun run attivo trovato in stg.pipeline_runs")
                run_id = row[0]
        finally:
            conn_tmp.close()

    now = datetime.now(timezone.utc)
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    COUNT(*)                                   AS checks_run,
                    COUNT(*) FILTER (WHERE status = 'Error')  AS checks_error,
                    COUNT(*) FILTER (WHERE status = 'Ok')     AS checks_ok
                FROM stg.check_results
                WHERE run_id = %s
            """, (run_id,))
            row = cur.fetchone()
            checks_run   = row[0] if row else 0
            checks_error = row[1] if row else 0
            checks_ok    = row[2] if row else 0

            cur.execute("""
                SELECT COALESCE(SUM(n_live_tup), 0)::integer
                FROM pg_stat_user_tables WHERE schemaname = 'raw'
            """)
            records_loaded = cur.fetchone()[0]

            cur.execute("""
                SELECT COUNT(*) FROM information_schema.tables
                WHERE table_schema = 'raw'
            """)
            tables_raw = cur.fetchone()[0]

            status = "success" if checks_error == 0 else "done_with_errors"

            cur.execute("""
                UPDATE stg.pipeline_runs SET
                    finished_at    = %s,
                    status         = %s,
                    records_loaded = %s,
                    checks_run     = %s,
                    checks_error   = %s,
                    checks_warning = 0,
                    notes          = %s
                WHERE run_id = %s
            """, (
                now, status, records_loaded, checks_run, checks_error,
                f"Ok: {checks_ok} | Error: {checks_error} | Tabelle raw: {tables_raw}",
                run_id,
            ))

        conn.commit()
        print(f"[OK] Run #{run_id} chiuso — status={status} | checks={checks_run} | errors={checks_error}")

        if os.path.exists(SEMAPHORE_PATH):
            os.remove(SEMAPHORE_PATH)

    finally:
        conn.close()

if __name__ == "__main__":
    main()
