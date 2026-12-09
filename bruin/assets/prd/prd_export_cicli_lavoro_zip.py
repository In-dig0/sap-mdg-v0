""" @bruin
name: prd.export_cicli_lavoro_zip
type: python
description: >
  Genera l'archivio ZIP di output per i cicli di lavoro (DM15_CICLI): S_GROUP, S_PLKO, S_MAPL,
  S_SEQUENCE, S_OPERATION, nell'ordine del modello SAP.
  S_OPERATION, S_PLKO e S_MAPL sono lette da prd (prd.merge_cicli: operazioni sostituite o
  aggiunte da stg.S_OPERATION_STG e cicli alternativi nuovi), le altre da raw; se la tabella prd
  non c'è si usa raw. Righe ordinate per le colonne chiave (PLNNR, PLNAL, PLNFL, VORNR). Nessuna esclusione di record orfani (CK408 segnala le anomalie nel report
  qualita, ma non blocca la scrittura dell'output).
  CK537: se attivo con il flag "Escludi dall'output" (default disattivato), il ciclo alternativo
  (PLNNR + PLNAL) con almeno un'operazione con centro di lavoro WORK_CNTR + WERKS_WORK_CNTR non
  presente in ref.SAP_EXPORT_CRHD (ARBPL + WERKS) è escluso per intero: tutte le sue righe di
  S_OPERATION, S_SEQUENCE, S_MAPL e S_PLKO; la riga di S_GROUP del gruppo (PLNNR) è esclusa solo
  se in S_PLKO non resta nessun altro ciclo alternativo del gruppo. Le righe escluse finiscono in
  discarded/<tabella>_discarded.xlsx.
  La condizione è valutata sulle righe finali (anche quelle da S_OPERATION_STG, con PLNNR già
  ricavato da S_MAPL), con la stessa regola del controllo.
  Il CSV usa separatore ";" e non include colonne audit.
  Un ZIP separato per ogni valore distinto di _source (da S_OPERATION).
  Output: /project/datalake/out_source_mdg/<_source>
depends:
  - prd.merge_cicli
  - stg.ck408_cicli_lavoro_orphans
  - stg.ck502_marc_mapl
  - stg.ck537_cicli_centro_lavoro_crhd
@bruin """

import os
import io
import csv
import zipfile
import logging
import math
import sys
import psycopg2

sys.path.insert(0, os.path.dirname(__file__))
from prd_output_lib import output_zip_path
from prd_merge_lib import exclusion_enabled
from prd_discard_lib import add_discards, flush_discards, reset_discards

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG, OUT_MDG  # noqa: E402

OUTPUT_DIR   = OUT_MDG
MASTER_TABLE = "S_OPERATION"
AUDIT_COLS   = {"_source", "_loaded_at", "_status", "_zip_source", "_xlsx_source"}

# Ordine tabelle nel ZIP (come nel modello SAP)
RAW_TABLES = [
    "S_GROUP",
    "S_PLKO",
    "S_MAPL",
    "S_SEQUENCE",
    "S_OPERATION",   # master
]
# Tabelle lette da prd se presenti (prd.merge_cicli), altrimenti da raw
PRD_TABLES = {"S_OPERATION", "S_PLKO", "S_MAPL"}
SCHEMA = {}   # tabella -> schema da cui leggerla, impostato in main()

# CK537: operazione con centro di lavoro indicato ma assente nell'anagrafica SAP dei centri di lavoro
CRHD = "SAP_EXPORT_CRHD"
CK537_MISSING = f"""(COALESCE(TRIM("WORK_CNTR"), '') <> '' AND NOT EXISTS (
    SELECT 1 FROM ref."{CRHD}" c
    WHERE TRIM(c."ARBPL") = TRIM("WORK_CNTR") AND TRIM(c."WERKS") = TRIM("WERKS_WORK_CNTR")))"""
EXCLUDE_CK537 = False   # impostato in main()
PLNNR, PLNAL = "PLNNR(k/*)", "PLNAL(k/*)"
GROUP_TABLE, HEADER_TABLE = "S_GROUP", "S_PLKO"


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def q(name):
    return '"' + name.replace('"', '""') + '"'


def get_distinct_sources(conn):
    """Recupera i valori distinti di _source dalla tabella master S_OPERATION."""
    with conn.cursor() as cur:
        cur.execute(
            f'SELECT DISTINCT "_source" FROM {SCHEMA[MASTER_TABLE]}."S_OPERATION"'
            ' WHERE "_source" IS NOT NULL ORDER BY 1'
        )
        return [r[0] for r in cur.fetchall()]


def get_columns(conn, table):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
        """, (SCHEMA.get(table, "raw"), table))
        return [r[0] for r in cur.fetchall() if r[0] not in AUDIT_COLS]


def table_exists(conn, table, schema="raw"):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM information_schema.tables"
            " WHERE table_schema=%s AND table_name=%s", (schema, table)
        )
        return cur.fetchone() is not None


def order_by(cols) -> str:
    """Ordine delle righe: colonne chiave (k) nell'ordine del file (PLNNR, PLNAL, PLNFL, VORNR...)."""
    keys = [c for c in cols if "(k" in c] or cols[:1]
    return ", ".join(f"TRIM({q(c)})" for c in keys)


def sanitize(val):
    if val is None: return ""
    if isinstance(val, float) and math.isnan(val): return ""
    if isinstance(val, str) and val.strip() == "NaN": return ""
    return val


def fetch_rows(conn, table, source_name, cols):
    fqt = SCHEMA.get(table, "raw") + "." + q(table)
    with conn.cursor() as cur:
        cur.execute(f'SELECT {", ".join(q(c) for c in cols)} FROM {fqt} WHERE "_source" = %s '
                    f'ORDER BY {order_by(cols)}', (source_name,))
        return cur.fetchall()


def get_ck537_exclusions(conn, source_name, header_rows, header_cols):
    """
    CK537: ({(PLNNR, PLNAL): motivo} dei cicli alternativi con un'operazione con centro di lavoro
    non in SAP, {PLNNR} dei gruppi senza più cicli alternativi in S_PLKO). Vuoti se non attiva.
    """
    if not EXCLUDE_CK537:
        return {}, set()
    fqt = SCHEMA[MASTER_TABLE] + "." + q(MASTER_TABLE)
    with conn.cursor() as cur:
        cur.execute(f"""
            SELECT TRIM({q(PLNNR)}), TRIM({q(PLNAL)}),
                   string_agg(DISTINCT TRIM("WORK_CNTR") || '/' || COALESCE(TRIM("WERKS_WORK_CNTR"), ''), ', ')
            FROM {fqt} WHERE "_source" = %s AND {CK537_MISSING} GROUP BY 1, 2
        """, (source_name,))
        bad = {(nr, al): f"Ciclo alternativo escluso: centro di lavoro [{wc}] non presente in SAP ({CRHD}: ARBPL + WERKS)"
               for nr, al, wc in cur.fetchall()}
    # gruppo da togliere da S_GROUP se tutti i suoi cicli alternativi in S_PLKO sono esclusi
    alts = {nr: set() for nr, _ in bad}
    if header_cols and PLNNR in header_cols and PLNAL in header_cols:
        ni, ai = header_cols.index(PLNNR), header_cols.index(PLNAL)
        for r in header_rows:
            nr = (r[ni] or "").strip()
            if nr in alts:
                alts[nr].add((r[ai] or "").strip())
    dead_groups = {nr for nr, als in alts.items() if all((nr, al) in bad for al in als)}
    if bad:
        log.warning("  *** [CK537] %d cicli alternativi ESCLUSI (operazioni, sequenze, assegnazioni materiale, "
                    "testate); %d gruppi senza altri cicli esclusi anche da %s", len(bad), len(dead_groups), GROUP_TABLE)
    return bad, dead_groups


def drop_ck537(table, cols, rows, bad, dead_groups, source_name):
    """Toglie le righe dei cicli alternativi esclusi da CK537 (e dei gruppi rimasti vuoti)."""
    if not bad or PLNNR not in cols:
        return rows
    ni = cols.index(PLNNR)
    nr = lambda r: (r[ni] or "").strip()
    if table == GROUP_TABLE:
        out = [r for r in rows if nr(r) in dead_groups]
        reason = "Gruppo escluso: tutti i suoi cicli alternativi hanno un centro di lavoro non presente in SAP"
    elif PLNAL in cols:
        ai = cols.index(PLNAL)
        key = lambda r: (nr(r), (r[ai] or "").strip())
        out = [r for r in rows if key(r) in bad]
        if table == MASTER_TABLE:
            wi, pi = cols.index("WORK_CNTR"), cols.index("WERKS_WORK_CNTR")
            reason = lambda r: bad[key(r)] + f" (questa operazione: [{(r[wi] or '').strip()}/{(r[pi] or '').strip()}])"
        else:
            reason = lambda r: bad[key(r)]
    else:
        return rows
    if not out:
        return rows
    add_discards(table, cols, out, "CK537", reason)
    log.warning("  *** [CK537] %s: %d righe escluse ('%s')", table, len(out), source_name)
    drop = set(map(id, out))
    return [r for r in rows if id(r) not in drop]


def to_csv(cols, rows) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
    writer.writerow(cols)
    writer.writerows([tuple(sanitize(v) for v in row) for row in rows])
    return buf.getvalue().encode("utf-8")


def build_zip(conn, source_name, cols_map):
    data = {t: fetch_rows(conn, t, source_name, c) for t, c in cols_map.items()}
    bad, dead_groups = get_ck537_exclusions(conn, source_name, data.get(HEADER_TABLE, []),
                                            cols_map.get(HEADER_TABLE))
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for table in RAW_TABLES:
            cols = cols_map.get(table)
            if not cols:
                log.warning("  SKIP raw.%s — tabella non trovata o senza colonne", table)
                continue
            rows = drop_ck537(table, cols, data[table], bad, dead_groups, source_name)
            csv_bytes = to_csv(cols, rows)
            n_rows = len(rows)
            if n_rows <= 0:
                log.info("  raw.%s: 0 righe per '%s' — skip", table, source_name)
                continue
            zf.writestr(f"{table}.csv", csv_bytes)
            master_label = " [master]" if table == MASTER_TABLE else ""
            log.info("  + %s.%s%s: %d righe", SCHEMA.get(table, "raw"), table, master_label, n_rows)
    buf.seek(0)
    return buf.read()


def main():
    global EXCLUDE_CK537
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    reset_discards(RAW_TABLES)
    conn = get_connection()

    try:
        with conn.cursor() as cur:
            EXCLUDE_CK537 = table_exists(conn, CRHD, "ref") and exclusion_enabled(cur, "CK537")
        log.info("CK537 esclusione operazioni con centro di lavoro non in SAP: %s",
                 "attiva" if EXCLUDE_CK537 else "non attiva")
        for table in RAW_TABLES:
            SCHEMA[table] = "prd" if table in PRD_TABLES and table_exists(conn, table, "prd") else "raw"
        if not table_exists(conn, MASTER_TABLE, SCHEMA[MASTER_TABLE]):
            log.warning("raw.%s non trovata — export annullato.", MASTER_TABLE)
            return

        sources = get_distinct_sources(conn)
        if not sources:
            log.warning("Nessun _source trovato in raw.%s — nulla da esportare.", MASTER_TABLE)
            return

        # Carica colonne una volta sola per tutte le tabelle
        cols_map = {}
        for table in RAW_TABLES:
            if table_exists(conn, table, SCHEMA[table]):
                cols = get_columns(conn, table)
                if cols:
                    cols_map[table] = cols
                else:
                    log.warning("  raw.%s — nessuna colonna, verra omessa.", table)
            else:
                log.warning("  raw.%s — tabella non trovata, verra omessa.", table)

        log.info("Sorgenti trovate: %s", sources)

        for source_name in sources:
            log.info("=== Generazione ZIP: %s ===", source_name)
            zip_bytes   = build_zip(conn, source_name, cols_map)
            output_path = output_zip_path(OUTPUT_DIR, source_name)
            with open(output_path, "wb") as f:
                f.write(zip_bytes)
            log.info("  ✓  %s  (%.1f KB)", output_path, len(zip_bytes) / 1024)

    finally:
        conn.close()
        flush_discards()

    log.info("=== export_cicli_lavoro_zip completato ===")


if __name__ == "__main__":
    main()
