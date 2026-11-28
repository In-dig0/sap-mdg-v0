"""
Libreria comune per i 3 asset prd.merge_*.
Non è un asset Bruin — viene importata dagli asset merge.
"""
import os
import sys
import re
import logging
import psycopg2

log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG  # noqa: E402

PRD_SCHEMA     = "prd"
STG_AUDIT_COLS = {"_status", "_source", "_loaded_at", "_xlsx_source"}


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def exclusion_enabled(cur, check_id: str) -> bool:
    """
    True se i record che non superano il check vanno esclusi dall'output: check attivo e
    flag "esclusione dall'output" attivo nel catalogo (pagina Check Catalog).
    """
    cur.execute(
        "SELECT COALESCE(is_active AND exclude_output, FALSE) FROM stg.check_catalog WHERE check_id = %s",
        (check_id,),
    )
    row = cur.fetchone()
    enabled = bool(row and row[0])
    if not enabled:
        log.info(f"  [{check_id}] esclusione dall'output non attiva (check o flag disattivati nel catalogo)")
    return enabled


def failing_keys(cur, check_id: str) -> set:
    """object_key con esito diverso da Ok nell'ultimo run del check (stg.check_results)."""
    cur.execute("""
        SELECT DISTINCT object_key FROM stg.check_results
        WHERE check_id = %s AND status <> 'Ok'
          AND run_id = (SELECT MAX(run_id) FROM stg.check_results WHERE check_id = %s)
    """, (check_id, check_id))
    return {r[0] for r in cur.fetchall()}


def get_columns(cur, schema: str, table: str) -> list[str]:
    cur.execute("""
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
    """, (schema, table))
    return [r[0] for r in cur.fetchall()]


# Colonne STG "<colonna>_out": valore corretto da scrivere in prd al posto di <colonna>
# (le colonne con il nome del file restano quelle dell'ERP e identificano la riga)
OUT_SUFFIX = "_out"


def get_key_columns(cols: list[str]) -> list[str]:
    return [c for c in cols if re.search(r"\(.*?k.*?\)", c) and not c.endswith(OUT_SUFFIX)]


def ensure_prd_schema(cur):
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {PRD_SCHEMA}")


def check_vat_vies_exists(cur) -> bool:
    """Verifica che stg.check_vat_vies esista."""
    cur.execute("""
        SELECT COUNT(*) FROM information_schema.tables
        WHERE table_schema = 'stg' AND table_name = 'check_vat_vies'
    """)
    return cur.fetchone()[0] > 0


VIES_TAXTYPE_COL = "TAXTYPE(k/*)"
VIES_TAXNUM_COL  = "TAXNUM(*)"


def _vat_number_sql(alias: str = "raw", taxnum_expr: str | None = None,
                    taxtype_expr: str | None = None) -> str:
    """
    P.IVA normalizzata come in check_vat_vies.vat_number: CC + numero, senza
    spazi, punti e trattini (stessa regola di normalize_taxnum() in CK801/CK803).
    taxnum_expr/taxtype_expr: espressioni SQL effettive (default: colonne di alias).
    """
    taxnum  = taxnum_expr or f"{alias}.{q(VIES_TAXNUM_COL)}"
    taxtype = taxtype_expr or f"{alias}.{q(VIES_TAXTYPE_COL)}"
    num = f"regexp_replace(UPPER({taxnum}), '[[:space:].-]', '', 'g')"
    cc  = f"UPPER(LEFT({taxtype}, 2))"
    return f"(CASE WHEN {num} LIKE {cc} || '%' THEN {num} ELSE {cc} || {num} END)"


def _vies_invalid_sql(alias: str = "raw", taxnum_expr: str | None = None,
                      taxtype_expr: str | None = None) -> str:
    """
    Condizione vera se il record è una P.IVA CEE (TAXTYPE '%0') il cui ULTIMO
    esito reale in stg.check_vat_vies è "UE non valida". La validità VIES è della
    P.IVA, quindi conta l'ultimo esito per quel numero, di qualunque cliente/fornitore
    e di qualunque run. Esclusi CACHED/PENDING (segnaposto) ed ERROR (servizio
    non raggiungibile: non dice nulla sulla validità).
    taxnum_expr/taxtype_expr: valori effettivi (es. corretti in STG) al posto delle colonne di alias.
    """
    return f"""(
            {taxtype_expr or f'{alias}.{q(VIES_TAXTYPE_COL)}'} LIKE '%0'
            AND (
                SELECT v.is_eu = TRUE AND v.vies_valid = FALSE
                FROM stg.check_vat_vies v
                WHERE v.vat_number = {_vat_number_sql(alias, taxnum_expr, taxtype_expr)}
                  AND v.check_status NOT IN ('CACHED', 'PENDING', 'ERROR')
                ORDER BY v.created_at DESC
                LIMIT 1
            ) IS TRUE
        )"""


def _log_vies_discards(cur, raw_fqt: str, vies_lifnr_col: str,
                       join_clause: str = "", taxnum_expr: str | None = None,
                       taxtype_expr: str | None = None, label: str | None = None):
    """
    Logga i record scartati dal filtro VIES: uno per codice + TAXTYPE + TAXNUM.
    join_clause/taxnum_expr/taxtype_expr: JOIN con STG e valori effettivi (corretti in STG se presenti).
    """
    taxnum  = taxnum_expr or f"raw.{q(VIES_TAXNUM_COL)}"
    taxtype = taxtype_expr or f"raw.{q(VIES_TAXTYPE_COL)}"
    cur.execute(f"""
        SELECT DISTINCT
            raw.{q(vies_lifnr_col)}, {taxtype}, {taxnum},
            {_vat_number_sql('raw', taxnum_expr, taxtype_expr)} AS vat_number
        FROM {raw_fqt} raw
        {join_clause}
        WHERE {_vies_invalid_sql('raw', taxnum_expr, taxtype_expr)}
        ORDER BY 1
    """)
    discarded = cur.fetchall()

    if not discarded:
        log.info("  ✓  VIES — nessun record scartato.")
        return

    col_headers = [vies_lifnr_col, VIES_TAXTYPE_COL, VIES_TAXNUM_COL, "vat_number (VIES)"]

    log.warning(
        f"  ⚠  VIES — {len(discarded)} record scartati da "
        f"{label or raw_fqt} (P.IVA CEE con ultimo esito VIES non valido):"
    )
    header = "  " + " | ".join(f"{h:<30}" for h in col_headers)
    log.warning(header)
    log.warning("  " + "-" * (len(header) - 2))
    for row in discarded:
        log.warning("  " + " | ".join(f"{str(v):<30}" for v in row))


def check_ck047_results_exists(cur) -> bool:
    """Verifica che stg.check_results abbia righe per CK047 con status != 'Ok'."""
    cur.execute("""
        SELECT COUNT(*) FROM information_schema.tables
        WHERE table_schema = 'stg' AND table_name = 'check_results'
    """)
    return cur.fetchone()[0] > 0


def _log_ck047_discards(cur, raw_fqt: str, ck047_lifnr_col: str, label: str | None = None):
    """
    Logga i record scartati dal filtro CK047 (coordinate bancarie IT non valide).
    Un record per LIFNR+BANKS+BANKL.
    """
    cur.execute(f"""
        SELECT
            raw.{q(ck047_lifnr_col)},
            raw."BANKS(k/*)",
            raw."BANKL(k)"
        FROM {raw_fqt} raw
        WHERE raw."BANKS(k/*)" = 'IT'
          AND NOT EXISTS (
            SELECT 1 FROM ref."SAP_EXPORT_BNKA_IT" b
            WHERE b."BANKS" = 'IT'
              AND b."BANKL" = raw."BANKL(k)"
              AND COALESCE(b."LOEVM", '') <> 'X'
          )
        ORDER BY raw.{q(ck047_lifnr_col)}, raw."BANKL(k)"
    """)
    discarded = cur.fetchall()

    if not discarded:
        log.info("  ✓  CK047 — nessun record scartato (coordinate bancarie IT tutte valide).")
        return

    log.warning(
        f"  ⚠  CK047 — {len(discarded)} record scartati da "
        f"{label or raw_fqt} (BANKS=IT, BANKL non presente o cancellata in ref.SAP_EXPORT_BNKA_IT):"
    )
    col_headers = [ck047_lifnr_col, "BANKS(k/*)", "BANKL(k)"]
    header = "  " + " | ".join(f"{h:<30}" for h in col_headers)
    log.warning(header)
    log.warning("  " + "-" * (len(header) - 2))
    for row in discarded:
        log.warning("  " + " | ".join(f"{str(v):<30}" for v in row))


def _log_ck048_discards(cur, raw_fqt: str, ck048_kunnr_col: str, label: str | None = None):
    """
    Logga i record scartati dal filtro CK048 (coordinate bancarie IT clienti non valide).
    Un record per KUNNR+BANKS+BANKL.
    """
    cur.execute(f"""
        SELECT
            raw.{q(ck048_kunnr_col)},
            raw."BANKS(k)",
            raw."BANKL(k)"
        FROM {raw_fqt} raw
        WHERE raw."BANKS(k)" = 'IT'
          AND NOT EXISTS (
            SELECT 1 FROM ref."SAP_EXPORT_BNKA_IT" b
            WHERE b."BANKS" = 'IT'
              AND b."BANKL" = raw."BANKL(k)"
              AND COALESCE(b."LOEVM", '') <> 'X'
          )
        ORDER BY raw.{q(ck048_kunnr_col)}, raw."BANKL(k)"
    """)
    discarded = cur.fetchall()

    if not discarded:
        log.info("  ✓  CK048 — nessun record scartato (coordinate bancarie IT clienti tutte valide).")
        return

    log.warning(
        f"  ⚠  CK048 — {len(discarded)} record scartati da "
        f"{label or raw_fqt} (BANKS=IT, BANKL non presente o cancellata in ref.SAP_EXPORT_BNKA_IT):"
    )
    col_headers = [ck048_kunnr_col, "BANKS(k)", "BANKL(k)"]
    header = "  " + " | ".join(f"{h:<30}" for h in col_headers)
    log.warning(header)
    log.warning("  " + "-" * (len(header) - 2))
    for row in discarded:
        log.warning("  " + " | ".join(f"{str(v):<30}" for v in row))


BANK_UE_REF = 'ref."SAP_EXPORT_BNKA_UE"'
BANK_UE_COLS = ("BANKL(k)", "IBAN(k)", "BKREF")   # BKREF = SWIFT indicato dall'ERP


def _bank_ue_call(banks_col: str, alias: str = "raw") -> str:
    """
    Chiamata a stg.fn_banca_estera (setup/fn_banca_estera.sql): unica regola per
    determinare la chiave banca di una coordinata estera (BANKL esatto, poi IBAN,
    poi SWIFT in BKREF), condivisa con i check CK055/CK056.
    """
    return (f'stg.fn_banca_estera({alias}.{q(banks_col)}, {alias}."BANKL(k)", '
            f'{alias}."IBAN(k)", {alias}."BKREF")')


def _bank_ue_invalid_sql(banks_col: str, alias: str = "raw") -> str:
    """Vera per una coordinata estera (BANKS <> 'IT') la cui chiave banca non è determinabile."""
    return (f"(COALESCE({alias}.{q(banks_col)}, '') <> 'IT' "
            f"AND (SELECT r.esito FROM {_bank_ue_call(banks_col, alias)} r) <> 'OK')")


def bank_ue_ready(cur) -> bool:
    """Anagrafica BNKA UE caricata e funzione stg.fn_banca_estera presente."""
    cur.execute("""
        SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = 'ref' AND tablename = 'SAP_EXPORT_BNKA_UE')
           AND EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                       WHERE n.nspname = 'stg' AND p.proname = 'fn_banca_estera')
    """)
    return cur.fetchone()[0]


def _log_bank_ue(cur, raw_fqt: str, key_col: str, banks_col: str, check_id: str,
                 label: str | None = None):
    """
    Logga le coordinate bancarie estere:
      - scartate (chiave banca non determinabile), con il motivo;
      - con chiave banca ricavata da IBAN o SWIFT e scritta in prd.
    """
    cur.execute(f"""
        SELECT raw.{q(key_col)}, raw.{q(banks_col)}, raw."BANKL(k)", raw."IBAN(k)", raw."BKREF",
               r.bankl, r.metodo, r.esito, r.dettaglio
        FROM {raw_fqt} raw
        CROSS JOIN LATERAL {_bank_ue_call(banks_col)} r
        WHERE COALESCE(raw.{q(banks_col)}, '') <> 'IT'
        ORDER BY 1, 2
    """)
    rows = cur.fetchall()
    scartate = [r for r in rows if r[7] != "OK"]
    ricavate = [r for r in rows if r[7] == "OK" and r[6] in ("IBAN", "SWIFT")]

    if scartate:
        log.warning(
            f"  ⚠  {check_id} — {len(scartate)} record scartati da {label or raw_fqt} "
            f"(BANKS<>IT, chiave banca non determinabile in {BANK_UE_REF}):"
        )
        for key, banks, bankl, iban, swift, _, _, esito, dettaglio in scartate:
            log.warning(f"    {key:<14} {banks or '':<3} {esito:<14} {dettaglio or ''}")
    else:
        log.info(f"  ✓  {check_id} — nessun record scartato (coordinate bancarie estere tutte valide).")

    if ricavate:
        log.info(f"  {check_id} — {len(ricavate)} chiavi banca (BANKL) ricavate e scritte in prd (BKREF svuotato):")
        for key, banks, _, iban, swift, bankl, metodo, _, _ in ricavate:
            fonte = f"IBAN {iban}" if metodo == "IBAN" else f"SWIFT {swift}"
            log.info(f"    {key:<14} {banks:<3} {fonte:<40} → BANKL {bankl}")


def _bank_incomplete_sql(alias: str = "raw") -> str:
    """Coordinata bancaria incompleta (regola di CK213/CK214): BANKL valorizzato ma BANKN o IBAN vuoti."""
    return (f"(COALESCE(TRIM({alias}.\"BANKL(k)\"), '') <> '' AND "
            f"(COALESCE(TRIM({alias}.\"BANKN(k)\"), '') = '' OR COALESCE(TRIM({alias}.\"IBAN(k)\"), '') = ''))")


def _log_bank_incomplete(cur, raw_fqt: str, key_col: str, banks_col: str, check_id: str,
                         label: str | None = None):
    cur.execute(f"""
        SELECT raw.{q(key_col)}, raw.{q(banks_col)}, raw."BANKL(k)", raw."BANKN(k)", raw."IBAN(k)"
        FROM {raw_fqt} raw WHERE {_bank_incomplete_sql()} ORDER BY 1
    """)
    rows = cur.fetchall()
    if not rows:
        log.info(f"  ✓  {check_id} — nessun record scartato (coordinate bancarie complete).")
        return
    log.warning(f"  ⚠  {check_id} — {len(rows)} record scartati da {label or raw_fqt} "
                f"(BANKL valorizzato ma BANKN o IBAN mancanti):")
    for key, banks, bankl, bankn, iban in rows:
        mancano = ", ".join(n for n, v in (("BANKN", bankn), ("IBAN", iban)) if not (v or "").strip())
        log.warning(f"    {key:<14} {banks or '':<3} BANKL {bankl:<12} mancano: {mancano}")


def merge_table(cur, raw_schema: str, raw_table: str,
                stg_schema: str, stg_table: str,
                prd_table: str,
                vies_filter: bool = False,
                vies_lifnr_col: str | None = None,
                vies_check_id: str | None = None,
                ck047_filter: bool = False,
                ck047_lifnr_col: str | None = None,
                ck048_filter: bool = False,
                ck048_kunnr_col: str | None = None,
                bank_ue_filter: bool = False,
                bank_ue_key_col: str | None = None,
                bank_ue_banks_col: str | None = None,
                bank_ue_check_id: str = "CK055/CK056",
                bank_incomplete_filter: bool = False,
                bank_incomplete_check_id: str = "CK213/CK214",
                stg_replace_by: str | None = None):
    """
    Merge raw + stg -> prd.
    - Colonne comuni: COALESCE(stg.col, raw.col) — preferenza a stg
    - Colonne STG "<col>_out" (es. TAXNUM(*)_out): se valorizzate sostituiscono <col>
      in prd, chiavi comprese; vuote = valore di raw. La colonna STG <col> con lo
      stesso nome del file serve solo a documentare il valore dell'ERP.
    - _source e _loaded_at: sempre da raw
    - _status esclusa da prd
    - Record stg con _status='DELETED' esclusi dal JOIN
    - Se la tabella STG non esiste, usa solo raw (nessun JOIN).
    - stg_replace_by (es. "LIFNR(k/*)"): le righe STG di un codice sostituiscono TUTTE le righe
      raw con lo stesso codice (chiavi comprese, corrette direttamente nelle colonne della STG);
      righe STG con _status='DELETED' escluse; _source e _loaded_at dalle righe raw del codice (ZIP
      di destinazione), altrimenti quello della STG. Nessun JOIN per chiave e nessuna *_out.
    - I filtri (VIES, CK047/CK048, banche estere, coordinate incomplete) e i loro log
      lavorano sui valori effettivi (raw con le correzioni STG), non su quelli dell'ERP:
      una coordinata corretta in STG non viene più scartata per il valore originale.
    - vies_filter=True: esclude TAXTYPE LIKE '%0' con PIVA EU non valida (check vies_check_id).
    Ogni filtro di esclusione si applica solo se il suo check ha l'esclusione dall'output
    attiva nel catalogo (exclusion_enabled); la chiave banca estera ricavata da
    bank_ue_filter è scritta in prd anche quando l'esclusione CK055/CK056 non è attiva.
    - ck047_filter=True: esclude record con BANKS=IT e BANKL non in ref.SAP_EXPORT_BNKA_IT (fornitori).
    - ck048_filter=True: esclude record con BANKS=IT e BANKL non in ref.SAP_EXPORT_BNKA_IT (clienti).
    - bank_ue_filter=True: coordinate bancarie estere (BANKS<>IT), regola stg.fn_banca_estera
      (CK055 fornitori, CK056 clienti): esclude quelle senza chiave banca determinabile,
      scrive in prd la chiave ricavata (da IBAN o SWIFT) e svuota BKREF.
    - bank_incomplete_filter=True: esclude le coordinate bancarie con BANKL valorizzato
      ma BANKN o IBAN mancanti (CK213 clienti, CK214 fornitori).
    """
    raw_fqt = f'{raw_schema}.{q(raw_table)}'
    stg_fqt = f'{stg_schema}.{q(stg_table)}'
    prd_fqt = f'{PRD_SCHEMA}.{q(prd_table)}'

    log.info(f"=== Merge: {raw_fqt} + {stg_fqt} -> {prd_fqt} ===")

    raw_cols = get_columns(cur, raw_schema, raw_table)
    stg_cols = get_columns(cur, stg_schema, stg_table)

    # Filtri di esclusione: solo se attivi nel catalogo per il check corrispondente
    vies_filter            = vies_filter and exclusion_enabled(cur, vies_check_id)
    ck047_filter           = ck047_filter and exclusion_enabled(cur, "CK047")
    ck048_filter           = ck048_filter and exclusion_enabled(cur, "CK048")
    bank_ue_exclude        = bank_ue_filter and exclusion_enabled(cur, bank_ue_check_id)
    bank_incomplete_filter = bank_incomplete_filter and exclusion_enabled(cur, bank_incomplete_check_id)

    if not raw_cols:
        log.warning(f"  {raw_fqt} non trovata — skip.")
        return

    has_stg = bool(stg_cols)
    if not has_stg:
        log.warning(f"  {stg_fqt} non trovata — uso solo raw (nessun JOIN STG).")

    key_cols = get_key_columns(raw_cols)
    if not key_cols:
        log.warning(f"  Nessuna colonna chiave in {raw_fqt} — skip.")
        return
    log.info(f"  Chiavi: {key_cols}")

    stg_data_cols = [
        c for c in stg_cols
        if c not in STG_AUDIT_COLS and c not in key_cols
    ]
    raw_col_set = set(raw_cols)
    common_cols = set(c for c in stg_data_cols if c in raw_col_set)
    log.info(f"  Colonne comuni raw<->stg (override da stg): {len(common_cols)}")

    # ---- SELECT ----
    # Usiamo la prima colonna chiave come sentinella: se il record STG esiste
    # (LEFT JOIN trovato) prendiamo SEMPRE il valore da STG, anche se NULL o
    # vuoto. Usiamo RAW solo quando il record STG è assente (sentinel IS NULL).
    stg_sentinel = q(key_cols[0]) if key_cols else None
    out_cols = ({c[:-len(OUT_SUFFIX)] for c in stg_cols if c.endswith(OUT_SUFFIX)} & raw_col_set
                if stg_sentinel else set())
    if out_cols:
        log.info(f"  Colonne sostituite dai valori STG *{OUT_SUFFIX}: {sorted(out_cols)}")

    def effective(col: str) -> str:
        """Valore effettivo di col: *_out di STG se valorizzata, override STG, raw."""
        if col in out_cols:
            out = q(col + OUT_SUFFIX)
            return (f"CASE WHEN stg.{stg_sentinel} IS NOT NULL AND COALESCE(TRIM(stg.{out}), '') <> '' "
                    f"THEN stg.{out} ELSE raw.{q(col)} END")
        if col in common_cols and stg_sentinel:
            return (f'CASE WHEN stg.{stg_sentinel} IS NOT NULL '
                    f'THEN stg.{q(col)} ELSE raw.{q(col)} END')
        return f'raw.{q(col)}'

    # Banche estere: chiave banca determinata da stg.fn_banca_estera (BANKL, IBAN o
    # SWIFT) e scritta in prd; BKREF (usato dall'ERP per lo SWIFT) svuotato
    fill_bank_ue = (
        bank_ue_filter and bank_ue_key_col and bank_ue_banks_col
        and all(c in raw_cols for c in (bank_ue_banks_col,) + BANK_UE_COLS)
        and bank_ue_ready(cur)
    )

    # ---- Sorgente: righe raw con le correzioni STG (valori effettivi), senza le DELETED.
    # Filtri e log lavorano su questa sorgente con l'alias raw.
    if has_stg and stg_replace_by:
        rk = q(stg_replace_by)
        stg_col_set = set(stg_cols)
        stg_parts = []
        for col in raw_cols:
            if col in ("_source", "_loaded_at"):
                stg_parts.append(f'COALESCE((SELECT MAX(r2.{q(col)}) FROM {raw_fqt} r2 '
                                 f'WHERE TRIM(r2.{rk}) = TRIM(s.{rk})), s.{q(col)}) AS {q(col)}')
            elif col in stg_col_set:
                stg_parts.append(f's.{q(col)}')
            else:
                stg_parts.append(f'NULL AS {q(col)}')
        log.info(f"  Righe STG sostitutive per {stg_replace_by}")
        src = (f"""(SELECT raw.* FROM {raw_fqt} raw
            WHERE NOT EXISTS (SELECT 1 FROM {stg_fqt} s WHERE TRIM(s.{rk}) = TRIM(raw.{rk}))
            UNION ALL
            SELECT """ + ", ".join(stg_parts) + f"""
            FROM {stg_fqt} s
            WHERE COALESCE(s."_status", '') <> 'DELETED')""")
    elif has_stg:
        src_parts = []
        for col in raw_cols:
            expr = f'raw.{q(col)}' if col in ("_source", "_loaded_at") else effective(col)
            src_parts.append(expr if expr == f'raw.{q(col)}' else f'{expr} AS {q(col)}')
        deleted_cond = " AND ".join(f'd.{q(k)} = raw.{q(k)}' for k in key_cols)
        src = (f"(SELECT " + ", ".join(src_parts) + f"""
            FROM {raw_fqt} raw
            LEFT JOIN {stg_fqt} stg ON """
               + " AND ".join(f'raw.{q(k)} = stg.{q(k)}' for k in key_cols)
               + f""" AND stg."_status" != 'DELETED'
            WHERE NOT EXISTS (SELECT 1 FROM {stg_fqt} d
                              WHERE {deleted_cond} AND d."_status" = 'DELETED'))""")
    else:
        src = raw_fqt

    select_parts = []
    for col in raw_cols:
        expr = f'raw.{q(col)}'
        if fill_bank_ue and col in ("BANKL(k)", "BKREF"):
            estera = f"COALESCE(raw.{q(bank_ue_banks_col)}, '') <> 'IT'"
            if col == "BANKL(k)":
                expr = (f"CASE WHEN {estera} "
                        f"THEN COALESCE((SELECT r.bankl FROM {_bank_ue_call(bank_ue_banks_col)} r), {expr}) "
                        f"ELSE {expr} END")
            else:
                expr = f"CASE WHEN {estera} THEN '' ELSE {expr} END"
        select_parts.append(expr if expr == f'raw.{q(col)}' else f'{expr} AS {q(col)}')
    select_sql = ",\n        ".join(select_parts)

    where_clauses = []

    # ---- Filtro VIES (P.IVA effettiva: già corretta in STG nella sorgente) ----
    if vies_filter and vies_lifnr_col:
        if check_vat_vies_exists(cur):
            if VIES_TAXTYPE_COL in raw_cols and VIES_TAXNUM_COL in raw_cols:
                log.info(
                    f"  Filtro VIES attivo (P.IVA CEE, TAXTYPE LIKE '%0': "
                    f"ultimo esito VIES per numero di P.IVA)"
                )
                where_clauses.append(f"NOT {_vies_invalid_sql('raw')}")
            else:
                log.warning(
                    f"  Filtro VIES saltato: colonne {VIES_TAXTYPE_COL} / "
                    f"{VIES_TAXNUM_COL} assenti in {raw_table}."
                )
        else:
            log.warning("  stg.check_vat_vies non trovata — filtro VIES saltato.")

    # ---- Filtro CK047 (coordinate bancarie IT non valide) ----
    if ck047_filter and ck047_lifnr_col:
        if check_ck047_results_exists(cur):
            bankl_col = "BANKL(k)"
            banks_col = "BANKS(k/*)"
            if bankl_col in raw_cols and banks_col in raw_cols:
                log.info(
                    f"  Filtro CK047 attivo su {q(ck047_lifnr_col)} "
                    f"(BANKS=IT, BANKL non presente o cancellata in ref.SAP_EXPORT_BNKA_IT)"
                )
                where_clauses.append(f"""NOT (
            raw.{q(banks_col)} = 'IT'
            AND NOT EXISTS (
                SELECT 1 FROM ref."SAP_EXPORT_BNKA_IT" b
                WHERE b."BANKS" = 'IT'
                  AND b."BANKL" = raw.{q(bankl_col)}
                  AND COALESCE(b."LOEVM", '') <> 'X'
            )
        )""")
            else:
                log.warning(
                    f"  Filtro CK047: colonne {bankl_col} o {banks_col} "
                    f"non trovate in {raw_fqt} — filtro saltato."
                )
        else:
            log.warning("  stg.check_results non trovata — filtro CK047 saltato.")

    # ---- Log record scartati da VIES (prima del DROP, un record per PIVA) ----
    if (vies_filter and vies_lifnr_col and check_vat_vies_exists(cur)
            and VIES_TAXTYPE_COL in raw_cols and VIES_TAXNUM_COL in raw_cols):
        _log_vies_discards(cur, src, vies_lifnr_col, label=raw_fqt)

    # ---- Log record scartati da CK047 (prima del DROP) ----
    if ck047_filter and ck047_lifnr_col and check_ck047_results_exists(cur):
        _log_ck047_discards(cur, src, ck047_lifnr_col, label=raw_fqt)

    # ---- Filtro CK048 (coordinate bancarie IT clienti non valide) ----
    if ck048_filter and ck048_kunnr_col:
        if check_ck047_results_exists(cur):  # riusa lo stesso check su stg.check_results
            bankl_col  = "BANKL(k)"
            banks_col  = "BANKS(k)"
            if bankl_col in raw_cols and banks_col in raw_cols:
                log.info(
                    f"  Filtro CK048 attivo su {q(ck048_kunnr_col)} "
                    f"(BANKS=IT, BANKL non presente o cancellata in ref.SAP_EXPORT_BNKA_IT)"
                )
                where_clauses.append(f"""NOT (
            raw.{q(banks_col)} = 'IT'
            AND NOT EXISTS (
                SELECT 1 FROM ref."SAP_EXPORT_BNKA_IT" b
                WHERE b."BANKS" = 'IT'
                  AND b."BANKL" = raw.{q(bankl_col)}
                  AND COALESCE(b."LOEVM", '') <> 'X'
            )
        )""")
            else:
                log.warning(
                    f"  Filtro CK048: colonne {bankl_col} o {banks_col} "
                    f"non trovate in {raw_fqt} — filtro saltato."
                )
        else:
            log.warning("  stg.check_results non trovata — filtro CK048 saltato.")

    # ---- Log record scartati da CK048 (prima del DROP) ----
    if ck048_filter and ck048_kunnr_col and check_ck047_results_exists(cur):
        _log_ck048_discards(cur, src, ck048_kunnr_col, label=raw_fqt)

    # ---- Filtro banche estere (CK055 fornitori / CK056 clienti) ----
    if bank_ue_exclude and bank_ue_key_col and bank_ue_banks_col:
        needed = [bank_ue_banks_col, *BANK_UE_COLS]
        if not all(c in raw_cols for c in needed):
            log.warning(f"  Filtro {bank_ue_check_id}: colonne {needed} non tutte presenti in {raw_fqt} — filtro saltato.")
        elif not bank_ue_ready(cur):
            log.warning(f"  {BANK_UE_REF} o stg.fn_banca_estera non disponibili — filtro {bank_ue_check_id} saltato.")
        else:
            log.info(
                f"  Filtro {bank_ue_check_id} attivo su {q(bank_ue_key_col)} "
                f"(BANKS<>IT: chiave banca da BANKL, IBAN o SWIFT in {BANK_UE_REF})"
            )
            where_clauses.append(f"NOT {_bank_ue_invalid_sql(bank_ue_banks_col)}")
            _log_bank_ue(cur, src, bank_ue_key_col, bank_ue_banks_col, bank_ue_check_id, label=raw_fqt)

    # ---- Filtro coordinate bancarie incomplete (CK213 clienti / CK214 fornitori) ----
    if bank_incomplete_filter:
        needed = ["BANKL(k)", "BANKN(k)", "IBAN(k)"]
        banks_col = bank_ue_banks_col or next((c for c in raw_cols if c.startswith("BANKS")), None)
        key_col = bank_ue_key_col or ck047_lifnr_col or ck048_kunnr_col
        if not all(c in raw_cols for c in needed) or not banks_col or not key_col:
            log.warning(f"  Filtro {bank_incomplete_check_id}: colonne {needed} non presenti in {raw_fqt} — filtro saltato.")
        else:
            log.info(f"  Filtro {bank_incomplete_check_id} attivo (BANKL valorizzato: BANKN e IBAN obbligatori)")
            where_clauses.append(f"NOT {_bank_incomplete_sql()}")
            _log_bank_incomplete(cur, src, key_col, banks_col, bank_incomplete_check_id, label=raw_fqt)

    # Costruita dopo TUTTI i filtri (prima il filtro CK048 veniva aggiunto
    # quando la WHERE era già stata composta e non veniva mai applicato)
    where_clause = ("WHERE " + "\n          AND ".join(where_clauses)
                    if where_clauses else "")

    # ---- DROP + CREATE ----
    cur.execute(f"DROP TABLE IF EXISTS {prd_fqt}")
    cur.execute(f"""
        CREATE TABLE {prd_fqt} AS
        SELECT
        {select_sql}
        FROM {src} raw
        {where_clause}
    """)

    cur.execute(f"SELECT COUNT(*) FROM {prd_fqt}")
    n = cur.fetchone()[0]
    log.info(f"  ✓  {prd_fqt}: {n} record")
