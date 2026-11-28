/* @bruin
name: setup.fn_fornitori_cli
type: pg.sql
depends:
  - setup.init_db
description: >
  Funzioni per i clienti già in SAP estesi al ruolo fornitore (flusso DM06-05a,
  raw."S_SUPPL_GEN#AddDatiGenerali", cliente di riferimento in REF_KUNNR).
  Unica fonte delle regole, usate dai check CK207/CK418/CK419 e da prd.export_suppliers_zip (CK418):
    - stg.fn_fornitori_da_clienti(): coppie fornitore (LIFNR) -> cliente (REF_KUNNR);
    - stg.fn_banche_fornitori(): coordinate bancarie dei fornitori ZBP (06a) e dei clienti
      estesi a fornitori (05a), con la tabella di origine e le correzioni delle tabelle _STG,
      per i check CK047/CK055/CK214/CK418;
    - stg.fn_norm_taxnum(taxtype, taxnum): identificativo fiscale normalizzato come in
      CK207/CK801/CK803 (maiuscolo, solo lettere e cifre, prefisso paese del TAXTYPE);
    - stg.fn_iban_uguale_cliente(lifnr, iban): l'IBAN del fornitore è tra quelli del
      cliente di riferimento in prd."S_CUST_BANK_DATA#ZBP-AppoggioBanca";
    - stg.fn_taxnum_uguale_cliente(lifnr, taxtype, taxnum): il cliente di riferimento ha
      lo stesso TAXTYPE con lo stesso identificativo in prd."S_CUST_TAXNUMBERS#ZBP-CodiciFisc".
  Le tabelle sono lette con SQL dinamico: se non sono caricate le funzioni non restituiscono
  righe (o FALSE), senza errori.
connection: mdg_postgres
@bruin */

CREATE OR REPLACE FUNCTION stg.fn_fornitori_da_clienti()
RETURNS TABLE (lifnr text, kunnr text)
LANGUAGE plpgsql STABLE
AS $$
BEGIN
    IF to_regclass('raw."S_SUPPL_GEN#AddDatiGenerali"') IS NULL THEN
        RETURN;
    END IF;
    RETURN QUERY EXECUTE
        'SELECT DISTINCT TRIM("LIFNR(k/*)")::text, TRIM("REF_KUNNR")::text
         FROM raw."S_SUPPL_GEN#AddDatiGenerali"
         WHERE length(TRIM("REF_KUNNR")) > 0';
END;
$$;

CREATE OR REPLACE FUNCTION stg.fn_norm_taxnum(p_taxtype text, p_taxnum text)
RETURNS text
LANGUAGE sql IMMUTABLE
AS $$
    SELECT CASE
               WHEN n = '' THEN NULL
               WHEN n LIKE UPPER(LEFT(COALESCE(p_taxtype, ''), 2)) || '%' THEN n
               ELSE UPPER(LEFT(COALESCE(p_taxtype, ''), 2)) || n
           END
    FROM (SELECT regexp_replace(UPPER(COALESCE(p_taxnum, '')), '[^A-Z0-9]', '', 'g') AS n) x
$$;

CREATE OR REPLACE FUNCTION stg.fn_iban_uguale_cliente(p_lifnr text, p_iban text)
RETURNS boolean
LANGUAGE plpgsql STABLE
AS $$
DECLARE
    v_iban  text := regexp_replace(UPPER(COALESCE(p_iban, '')), '[^A-Z0-9]', '', 'g');
    v_found boolean;
BEGIN
    IF v_iban = '' OR to_regclass('prd."S_CUST_BANK_DATA#ZBP-AppoggioBanca"') IS NULL THEN
        RETURN FALSE;
    END IF;
    EXECUTE
        'SELECT EXISTS (
             SELECT 1
             FROM stg.fn_fornitori_da_clienti() fc
             JOIN prd."S_CUST_BANK_DATA#ZBP-AppoggioBanca" c ON TRIM(c."KUNNR(k/*)") = fc.kunnr
             WHERE fc.lifnr = TRIM($1)
               AND regexp_replace(UPPER(c."IBAN(k)"), ''[^A-Z0-9]'', '''', ''g'') = $2)'
        INTO v_found
        USING p_lifnr, v_iban;
    RETURN v_found;
END;
$$;

CREATE OR REPLACE FUNCTION stg.fn_taxnum_uguale_cliente(p_lifnr text, p_taxtype text, p_taxnum text)
RETURNS boolean
LANGUAGE plpgsql STABLE
AS $$
DECLARE
    v_num   text := stg.fn_norm_taxnum(p_taxtype, p_taxnum);
    v_found boolean;
BEGIN
    IF v_num IS NULL OR COALESCE(TRIM(p_taxtype), '') = ''
       OR to_regclass('prd."S_CUST_TAXNUMBERS#ZBP-CodiciFisc"') IS NULL THEN
        RETURN FALSE;
    END IF;
    EXECUTE
        'SELECT EXISTS (
             SELECT 1
             FROM stg.fn_fornitori_da_clienti() fc
             JOIN prd."S_CUST_TAXNUMBERS#ZBP-CodiciFisc" c ON TRIM(c."KUNNR(k/*)") = fc.kunnr
             WHERE fc.lifnr = TRIM($1)
               AND c."TAXTYPE(k/*)" = TRIM($2)
               AND stg.fn_norm_taxnum(c."TAXTYPE(k/*)", c."TAXNUM(*)") = $3)'
        INTO v_found
        USING p_lifnr, p_taxtype, v_num;
    RETURN v_found;
END;
$$;

-- Coordinate bancarie dei fornitori: ZBP (DM06-06a) e clienti estesi a fornitori (DM06-05a),
-- con gli stessi nomi di colonna delle tabelle raw; le tabelle non caricate sono saltate.
-- Valori effettivi: se esiste la tabella STG (<tabella>_STG; per il 05a
-- S_SUPPL_BANK#ZBP_AddAppoggioBanca_STG; correzioni dell'amministratore), le righe
-- STG di un fornitore (LIFNR) sostituiscono tutte le sue righe dell'ERP; le righe STG con
-- _status = 'DELETED' sono escluse. Stessa regola di prd_merge_lib.merge_table (stg_replace_by).
CREATE OR REPLACE FUNCTION stg.fn_banche_fornitori()
RETURNS TABLE (
    source_table  text,
    "LIFNR(k/*)"  text,
    "BANKS(k/*)"  text,
    "BANKL(k)"    text,
    "BANKN(k)"    text,
    "IBAN(k)"     text,
    "BKREF"       text,
    "_source"     text
)
LANGUAGE plpgsql STABLE
AS $$
DECLARE
    v_table text;
    v_stg   text;
    v_cols  CONSTANT text := '"LIFNR(k/*)"::text, "BANKS(k/*)"::text, "BANKL(k)"::text, '
                             '"BANKN(k)"::text, "IBAN(k)"::text, "BKREF"::text';
BEGIN
    FOREACH v_table IN ARRAY ARRAY['S_SUPP_BANK#ZBP_AppoggioBanca', 'S_SUPP_BANK#ZBP_AddAppoggioBanca'] LOOP
        CONTINUE WHEN to_regclass(format('raw.%I', v_table)) IS NULL;
        -- STG delle banche 05a con il nome del file nello ZIP (S_SUPPL_BANK#...)
        v_stg := CASE v_table WHEN 'S_SUPP_BANK#ZBP_AddAppoggioBanca'
                              THEN 'S_SUPPL_BANK#ZBP_AddAppoggioBanca_STG'
                              ELSE v_table || '_STG' END;
        IF to_regclass(format('stg.%I', v_stg)) IS NULL THEN
            RETURN QUERY EXECUTE format('SELECT %L::text, %s, "_source"::text FROM raw.%I',
                                        v_table, v_cols, v_table);
        ELSE
            RETURN QUERY EXECUTE format(
                'SELECT %1$L::text, %2$s, "_source"::text FROM raw.%3$I r
                 WHERE NOT EXISTS (SELECT 1 FROM stg.%4$I s WHERE TRIM(s."LIFNR(k/*)") = TRIM(r."LIFNR(k/*)"))
                 UNION ALL
                 SELECT %1$L::text, %2$s,
                        COALESCE((SELECT MAX(r2."_source") FROM raw.%3$I r2
                                  WHERE TRIM(r2."LIFNR(k/*)") = TRIM(s."LIFNR(k/*)")), s."_source")::text
                 FROM stg.%4$I s
                 WHERE COALESCE(s."_status", '''') <> ''DELETED''',
                v_table, v_cols, v_table, v_stg);
        END IF;
    END LOOP;
END;
$$;
