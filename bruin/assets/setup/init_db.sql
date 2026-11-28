/* @bruin
name: setup.init_db
type: pg.sql
description: >
  Inizializza il database MDG ad ogni run della pipeline.
  Crea schemi, tabelle e sequence se non esistono già.
  Completamente idempotente grazie a IF NOT EXISTS e ON CONFLICT.
  Deve essere il primo asset ad eseguire, prima di pipeline_run_open.
connection: mdg_postgres
@bruin */

-- =============================================================================
-- Schemi
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ref;
CREATE SCHEMA IF NOT EXISTS stg;

-- =============================================================================
-- stg.check_catalog
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg.check_catalog (
    check_id        VARCHAR(20)  NOT NULL,
    check_desc      TEXT         NOT NULL,
    category        VARCHAR(50)  NOT NULL,
    target_table    VARCHAR(100) NOT NULL,
    target_field    VARCHAR(100) NOT NULL,
    ref_table       VARCHAR(100),
    check_type      VARCHAR(20)  NOT NULL DEFAULT 'EXISTENCE',
    severity        VARCHAR(10)  NOT NULL DEFAULT 'Error',
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_check_catalog PRIMARY KEY (check_id)
);

-- =============================================================================
-- stg.pipeline_run_seq — sequence progressiva per run_id
-- =============================================================================
CREATE SEQUENCE IF NOT EXISTS stg.pipeline_run_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

-- =============================================================================
-- stg.pipeline_runs
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg.pipeline_runs (
    run_id          INTEGER      NOT NULL DEFAULT nextval('stg.pipeline_run_seq'),
    pipeline_name   VARCHAR(100) NOT NULL,
    started_at      TIMESTAMP    NOT NULL,
    finished_at     TIMESTAMP,
    status          VARCHAR(30)  NOT NULL DEFAULT 'running',
    records_loaded  INTEGER,
    checks_run      INTEGER,
    checks_error    INTEGER,
    checks_warning  INTEGER,
    notes           TEXT,
    CONSTRAINT pk_pipeline_runs PRIMARY KEY (run_id)
);

-- Opzioni del run scelte nella pagina Gestione pipeline (prd_output_lib.run_options):
--   opt_full           estrazione "full", gli oggetti già presenti in SAP non sono esclusi
--   opt_original_codes BP con il codice del vecchio ERP, senza trascodifica nel codice SAP
ALTER TABLE stg.pipeline_runs
    ADD COLUMN IF NOT EXISTS opt_full           BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS opt_original_codes BOOLEAN NOT NULL DEFAULT FALSE;
-- Ambiente SAP del run (MDG_ENV, es. DS4-200; DEFAULT senza ambiente)
ALTER TABLE stg.pipeline_runs
    ADD COLUMN IF NOT EXISTS mdg_env VARCHAR(20) NOT NULL DEFAULT 'DEFAULT';

-- Opzioni richieste dall'API all'avvio (una sola riga): setup.pipeline_run_open le copia nel
-- run che apre e cancella la richiesta (i run avviati da terminale usano i valori di default)
CREATE TABLE IF NOT EXISTS stg.pipeline_run_request (
    id                 INTEGER   NOT NULL DEFAULT 1 PRIMARY KEY CHECK (id = 1),
    opt_full           BOOLEAN   NOT NULL DEFAULT FALSE,
    opt_original_codes BOOLEAN   NOT NULL DEFAULT FALSE,
    requested_at       TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP
);

-- =============================================================================
-- stg.check_results
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg.check_results (
    id              BIGSERIAL    NOT NULL,
    source_table    VARCHAR(100) NOT NULL,
    category        VARCHAR(50)  NOT NULL,
    object_key      VARCHAR(100) NOT NULL,
    check_id        VARCHAR(20)  NOT NULL,
    message         TEXT         NOT NULL,
    status          VARCHAR(10)  NOT NULL,
    run_id          INTEGER,
    zip_source      TEXT,
    created_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_check_results PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS idx_check_results_status
    ON stg.check_results (status);
CREATE INDEX IF NOT EXISTS idx_check_results_category
    ON stg.check_results (category);
CREATE INDEX IF NOT EXISTS idx_check_results_check_id
    ON stg.check_results (check_id);
CREATE INDEX IF NOT EXISTS idx_check_results_run_id
    ON stg.check_results (run_id);
CREATE INDEX IF NOT EXISTS idx_check_results_created_at
    ON stg.check_results (created_at DESC);

-- =============================================================================
-- stg.export_filter — estrazione ristretta (test): codici cliente da esportare
-- Se contiene righe, gli export generano anche ZIP ristretti in out_source_mdg/test.
-- Gestita dalla pagina Gestione Pipeline (API /db/export-filter).
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg.export_filter (
    kunnr           VARCHAR(20)  NOT NULL,
    created_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_export_filter PRIMARY KEY (kunnr)
);

-- =============================================================================
-- stg.export_filter_ordini — estrazione ristretta (test) degli ordini di acquisto: numeri
-- d'ordine (EBELN, colonna kunnr come gli altri elenchi) del DM27. Se contiene righe,
-- prd.export_ordini_acquisto_zip genera anche lo ZIP ristretto in out_source_mdg/test.
-- Gestita dalla pagina Gestione Pipeline (API /db/export-filter-ordini).
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg.export_filter_ordini (
    kunnr           VARCHAR(20)  NOT NULL,
    created_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_export_filter_ordini PRIMARY KEY (kunnr)
);

-- =============================================================================
-- stg.export_exclude_add — clienti con dati aggiuntivi (interlocutori, credito) già
-- caricati in SAP: esclusi dagli ZIP DM06-03b e DM06-07a.
-- Gestita dalla pagina Gestione Pipeline (API /db/export-exclude-add).
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg.export_exclude_add (
    kunnr           VARCHAR(20)  NOT NULL,
    created_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_export_exclude_add PRIMARY KEY (kunnr)
);

-- =============================================================================
-- stg.export_exclude_fornitori_cli — clienti estesi a fornitori (flusso DM06-05a) già
-- caricati in SAP: codice cliente (REF_KUNNR) o codice fornitore (LIFNR), esclusi dallo
-- ZIP DM06-05a. Gestita dalla pagina Gestione Pipeline (API /db/export-exclude-fornitori-cli).
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg.export_exclude_fornitori_cli (
    kunnr           VARCHAR(20)  NOT NULL,
    created_at      TIMESTAMP    NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_export_exclude_fornitori_cli PRIMARY KEY (kunnr)
);

-- =============================================================================
-- stg."S_CUST_TAXNUMBERS#ZBP-CodiciFisc_STG" — eccezioni ai codici fiscali dei
-- clienti, inserite a mano (pagina Modifica Tabelle). Le colonne del file ERP
-- identificano la riga (KUNNR + TAXTYPE) e ne riportano i valori originali;
-- "TAXTYPE(k/*)_out" e "TAXNUM(*)_out" contengono i valori corretti, scritti in prd
-- e negli ZIP (vuote = valore originale). _status = 'DELETED' esclude la riga dall'output.
-- CK801/CK802 verificano la P.IVA effettiva.
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg."S_CUST_TAXNUMBERS#ZBP-CodiciFisc_STG" (
    "KUNNR(k/*)"    TEXT,
    "TAXTYPE(k/*)"  TEXT,
    "TAXNUM(*)"     TEXT,
    "TAXTYPE(k/*)_out" TEXT,
    "TAXNUM(*)_out" TEXT,
    "_status"       TEXT DEFAULT 'EXISTS',
    "_source"       TEXT,
    "_loaded_at"    TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS "uidx_s_cust_taxnumbers_zbp_codicifisc_stg"
    ON stg."S_CUST_TAXNUMBERS#ZBP-CodiciFisc_STG" ("KUNNR(k/*)", "TAXTYPE(k/*)");

-- =============================================================================
-- stg."S_CUST_TAXNUMBERS#ZDM-CodiciFisc_STG" — eccezioni ai codici fiscali dei
-- destinatari merci dei clienti (flusso DM06-02a), stessa gestione della tabella
-- dei clienti qui sopra (KUNNR + TAXTYPE identificano la riga, colonne *_out con
-- i valori corretti, _status = 'DELETED' esclude la riga). Usata da
-- prd.merge_taxnumbers_dest_merci e da CK801/CK802 (P.IVA effettiva).
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg."S_CUST_TAXNUMBERS#ZDM-CodiciFisc_STG" (
    "KUNNR(k/*)"    TEXT,
    "TAXTYPE(k/*)"  TEXT,
    "TAXNUM(*)"     TEXT,
    "TAXTYPE(k/*)_out" TEXT,
    "TAXNUM(*)_out" TEXT,
    "_status"       TEXT DEFAULT 'EXISTS',
    "_source"       TEXT,
    "_loaded_at"    TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS "uidx_s_cust_taxnumbers_zdm_codicifisc_stg"
    ON stg."S_CUST_TAXNUMBERS#ZDM-CodiciFisc_STG" ("KUNNR(k/*)", "TAXTYPE(k/*)");

-- =============================================================================
-- stg."S_SUPPL_TAXNUMBERS#ZBP_CodiciFisc_STG" — eccezioni ai codici fiscali dei
-- fornitori, stessa gestione della tabella dei clienti qui sopra (LIFNR + TAXTYPE
-- identificano la riga, colonne *_out con i valori corretti). Usata da
-- prd.merge_taxnumbers_fornitori e da CK803/CK804 (P.IVA effettiva).
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg."S_SUPPL_TAXNUMBERS#ZBP_CodiciFisc_STG" (
    "LIFNR(k/*)"    TEXT,
    "TAXTYPE(k/*)"  TEXT,
    "TAXNUM(*)"     TEXT,
    "TAXTYPE(k/*)_out" TEXT,
    "TAXNUM(*)_out" TEXT,
    "_status"       TEXT DEFAULT 'EXISTS',
    "_source"       TEXT,
    "_loaded_at"    TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS "uidx_s_suppl_taxnumbers_zbp_codicifisc_stg"
    ON stg."S_SUPPL_TAXNUMBERS#ZBP_CodiciFisc_STG" ("LIFNR(k/*)", "TAXTYPE(k/*)");

-- =============================================================================
-- stg."S_SUPPL_GEN#ZDM_DatiGenerali_STG" — indirizzi bonificati dei fornitori
-- destinatari merci (flusso DM06-02b), stesse colonne dello STG dei fornitori ZBP.
-- stg.detect_new_records vi inserisce come NEW i record nuovi di
-- raw."S_SUPPL_GEN#ZDM_DatiGenerali"; prd.merge_fornitori_dm li unisce al raw.
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg."S_SUPPL_GEN#ZDM_DatiGenerali_STG" (
    "LIFNR(k/*)"    TEXT,
    "NAME_FIRST"    TEXT,
    "NAME_LAST"     TEXT,
    "NAME_FIRST_P"  TEXT,
    "NAME_LAST_P"   TEXT,
    "STREET"        TEXT,
    "STR_SUPPL3"    TEXT,
    "POST_CODE1"    TEXT,
    "CITY1"         TEXT,
    "COUNTRY"       TEXT,
    "REGION"        TEXT,
    "TELNR_LONG"    TEXT,
    "_status"       TEXT DEFAULT 'EXISTS',
    "_source"       TEXT,
    "_loaded_at"    TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS "uidx_s_suppl_gen_zdm_datigenerali_stg"
    ON stg."S_SUPPL_GEN#ZDM_DatiGenerali_STG" ("LIFNR(k/*)");

-- =============================================================================
-- stg."S_SUPP_BANK#ZBP_AppoggioBanca_STG" — correzioni alle coordinate bancarie dei
-- fornitori (flusso DM06-06a, e vettori DM06-01a), inserite e corrette a mano dall'amministratore
-- (pagina Modifica Tabelle), con le stesse colonne del file ERP. Le righe STG di un fornitore
-- (LIFNR) sostituiscono tutte le sue coordinate dell'ERP; _status = 'DELETED' esclude la riga.
-- Usata da prd.merge_banche_fornitori e da stg.fn_banche_fornitori (CK047/CK055/CK214).
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg."S_SUPP_BANK#ZBP_AppoggioBanca_STG" (
    "LIFNR(k/*)"    TEXT,
    "BANKS(k/*)"    TEXT,
    "BANKL(k)"      TEXT,
    "BANKN(k)"      TEXT,
    "IBAN(k)"       TEXT,
    "BKONT"         TEXT,
    "XEZER"         TEXT,
    "BKREF"         TEXT,
    "KOINH"         TEXT,
    "EBPP_ACCNAME"  TEXT,
    "EMC_USER_ID"   TEXT,
    "_status"       TEXT DEFAULT 'EXISTS',
    "_source"       TEXT,
    "_loaded_at"    TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS "uidx_s_supp_bank_zbp_appoggiobanca_stg"
    ON stg."S_SUPP_BANK#ZBP_AppoggioBanca_STG" ("LIFNR(k/*)", "BANKS(k/*)", "BANKL(k)", "BANKN(k)", "IBAN(k)");

-- =============================================================================
-- stg."S_SUPPL_BANK#ZBP_AddAppoggioBanca_STG" — correzioni alle coordinate bancarie dei
-- clienti estesi a fornitori (flusso DM06-05a, raw."S_SUPP_BANK#ZBP_AddAppoggioBanca"; nello ZIP
-- S_SUPPL_BANK#ZBP_AddAppoggioBanca.csv), con le stesse colonne del file ERP e le stesse regole
-- della tabella sopra: le righe STG di un fornitore (LIFNR) sostituiscono tutte le sue coordinate
-- dell'ERP; _status = 'DELETED' esclude la riga.
-- Usata da prd.merge_banche_fornitori e da stg.fn_banche_fornitori (CK047/CK055/CK214/CK418).
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg."S_SUPPL_BANK#ZBP_AddAppoggioBanca_STG" (
    "LIFNR(k/*)"    TEXT,
    "RUN_ID(k/*)"   TEXT,
    "BANKS(k/*)"    TEXT,
    "BANKL(k)"      TEXT,
    "BANKN(k)"      TEXT,
    "IBAN(k)"       TEXT,
    "BKONT"         TEXT,
    "XEZER"         TEXT,
    "BKREF"         TEXT,
    "KOINH"         TEXT,
    "EBPP_ACCNAME"  TEXT,
    "EMC_USER_ID"   TEXT,
    "_status"       TEXT DEFAULT 'EXISTS',
    "_source"       TEXT,
    "_loaded_at"    TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS "uidx_s_suppl_bank_zbp_addappoggiobanca_stg"
    ON stg."S_SUPPL_BANK#ZBP_AddAppoggioBanca_STG"
       ("LIFNR(k/*)", "RUN_ID(k/*)", "BANKS(k/*)", "BANKL(k)", "BANKN(k)", "IBAN(k)");
