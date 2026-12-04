""" @bruin
name: prd.export_bom_zip
type: python
description: >
  Genera l'archivio ZIP di output per le distinte base (BOM).
  Tabelle coinvolte:
    - S_BOM_HEADER  (intestazioni distinta base)
    - S_BOM_ITEM    (componenti distinta base)
  Con l'esclusione dall'output di CK406 attiva nel catalogo (default: attivata), le posizioni
  (S_BOM_ITEM) senza testata in S_BOM_HEADER con stesso MATNR e WERKS non sono esportate e
  finiscono in S_BOM_ITEM_discarded.xlsx.
  Con l'esclusione dall'output di CK428 attiva (default: attivata), le posizioni con un
  componente (IDNRK) già presente nella stessa distinta (MATNR, WERKS, STLAN, STLAL) non sono
  esportate: resta la prima occorrenza (POSNR più basso), le successive finiscono negli scarti.
  Con l'esclusione dall'output di CK527 attiva nel catalogo (default: disattivata), le
  distinte con materiale padre o un componente non ancora migrati in SAP non sono esportate:
  testata e tutte le posizioni (chiave MATNR, WERKS, STLAN, STLAL) finiscono in
  <tabella>_discarded.xlsx.
  Allo stesso modo con l'esclusione dall'output di CK505 attiva (default: disattivata): le distinte
  con almeno un componente non esteso alla divisione in S_MARC non sono esportate (testata e tutte
  le posizioni, non solo la posizione con il problema).
  Il CSV usa separatore ";" e non include colonne audit.
  Un ZIP separato per ogni valore distinto di _source.
  Output: /project/datalake/out_source_mdg/<_source>
depends:
  - stg.ck406_bom_item_header_orphans
  - stg.ck428_bom_item_componente_duplicato
  - stg.ck527_bom_materiale_in_sap_marc
  - stg.ck505_bom_item_in_marc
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
from prd_discard_lib import add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled, failing_keys

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG, OUT_MDG  # noqa: E402

OUTPUT_DIR = OUT_MDG
AUDIT_COLS = {"_source", "_loaded_at", "_status", "_zip_source", "_xlsx_source"}
RAW_TABLES = ["S_BOM_HEADER", "S_BOM_ITEM"]
BOM_KEY_COLS = ["MATNR(k/*)", "WERKS(k)", "STLAN(k/*)", "STLAL(k/*)"]   # chiave della distinta


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def q(name):
    return '"' + name.replace('"', '""') + '"'


def get_distinct_sources(conn):
    with conn.cursor() as cur:
        cur.execute('SELECT DISTINCT "_source" FROM raw."S_BOM_HEADER" WHERE "_source" IS NOT NULL ORDER BY 1')
        return [r[0] for r in cur.fetchall()]


def get_columns(conn, table):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = 'raw' AND table_name = %s
            ORDER BY ordinal_position
        """, (table,))
        return [r[0] for r in cur.fetchall() if r[0] not in AUDIT_COLS]


def table_exists(conn, table):
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM information_schema.tables WHERE table_schema='raw' AND table_name=%s", (table,))
        return cur.fetchone() is not None


# Check che escludono l'intera distinta (testata e posizioni) e motivo negli scarti
BOM_EXCLUSION_CHECKS = {
    "CK527": "Distinta con materiale padre o componente non migrato in SAP nella divisione",
    "CK505": "Distinta con componente non esteso alla divisione nell'anagrafica materiali (S_MARC)",
}


def get_excluded_boms(conn) -> dict:
    """
    Chiave MATNR|WERKS|STLAN|STLAL -> (check, motivo) delle distinte con un esito non Ok
    (testata o posizione) dei check di BOM_EXCLUSION_CHECKS con l'esclusione dall'output attiva.
    Una distinta segnalata da più check prende il primo.
    """
    boms = {}
    with conn.cursor() as cur:
        for check_id, reason in BOM_EXCLUSION_CHECKS.items():
            if not exclusion_enabled(cur, check_id):
                continue
            keys = {"|".join(key.split("|")[:len(BOM_KEY_COLS)]) for key in failing_keys(cur, check_id)}
            new = keys - boms.keys()
            boms.update({k: (check_id, reason) for k in new})
            if keys:
                log.warning("  *** [%s] %d distinte base ESCLUSE (testata e posizioni): %s",
                            check_id, len(keys), reason)
    return boms


ORPHAN_CHECK  = "CK406"
ORPHAN_REASON = "Posizione senza testata della distinta in S_BOM_HEADER (stesso MATNR e WERKS)"


def get_header_pairs(conn) -> set | None:
    """
    CK406: coppie (MATNR, WERKS) delle testate, per escludere le posizioni orfane; None se
    l'esclusione dall'output di CK406 non è attiva.
    """
    with conn.cursor() as cur:
        if not exclusion_enabled(cur, ORPHAN_CHECK):
            return None
        cur.execute('SELECT DISTINCT "MATNR(k/*)", "WERKS(k)" FROM raw."S_BOM_HEADER"')
        return set(cur.fetchall())


DUP_CHECK  = "CK428"
DUP_REASON = "Componente già presente nella distinta in una posizione precedente (POSNR più basso)"


def split_duplicate_components(rows, cols):
    """
    CK428: divide le posizioni in (da tenere, duplicate). Per ogni distinta (BOM_KEY_COLS) e
    componente IDNRK valorizzato resta la posizione con POSNR più basso (a parità, ITMID).
    """
    key_idx = [cols.index(c) for c in BOM_KEY_COLS]
    ci, pi, ii = cols.index("IDNRK"), cols.index("POSNR(*)"), cols.index("ITMID(k/*)")
    first = {}
    for n, row in enumerate(rows):
        comp = (row[ci] or "").strip()
        if not comp:
            continue
        key = (*(row[i] for i in key_idx), comp)
        order = (int(row[pi]) if (row[pi] or "").strip().isdigit() else 0, row[ii] or "", n)
        if key not in first or order < first[key][0]:
            first[key] = (order, n)
    keep_n = {n for _, n in first.values()}
    kept, dups = [], []
    for n, row in enumerate(rows):
        is_dup = (row[ci] or "").strip() and n not in keep_n
        (dups if is_dup else kept).append(row)
    return kept, dups


def fetch_table_csv(conn, table, source_name, cols, excluded, header_pairs=None, drop_dups=False):
    fqt      = "raw." + q(table)
    col_list = ", ".join(q(c) for c in cols)
    with conn.cursor() as cur:
        cur.execute(f'SELECT {col_list} FROM {fqt} WHERE "_source" = %s ORDER BY 1', (source_name,))
        rows = cur.fetchall()
    if excluded:
        idx = [cols.index(c) for c in BOM_KEY_COLS]
        bom_key = lambda row: "|".join(row[i] or "" for i in idx)
        discarded = [row for row in rows if bom_key(row) in excluded]
        for check_id in sorted({excluded[bom_key(r)][0] for r in discarded}):
            sel = [r for r in discarded if excluded[bom_key(r)][0] == check_id]
            add_discards(table, cols, sel, check_id, excluded[bom_key(sel[0])][1])
        rows = [row for row in rows if bom_key(row) not in excluded]
    if header_pairs is not None and table == "S_BOM_ITEM":
        mi, wi = cols.index("MATNR(k/*)"), cols.index("WERKS(k)")
        orphans = [row for row in rows if (row[mi], row[wi]) not in header_pairs]
        if orphans:
            add_discards(table, cols, orphans, ORPHAN_CHECK, ORPHAN_REASON)
            log.warning("  *** [%s] %d posizioni senza testata ESCLUSE da '%s'",
                        ORPHAN_CHECK, len(orphans), source_name)
            rows = [row for row in rows if (row[mi], row[wi]) in header_pairs]
    if drop_dups and table == "S_BOM_ITEM":
        rows, dups = split_duplicate_components(rows, cols)
        if dups:
            add_discards(table, cols, dups, DUP_CHECK, DUP_REASON)
            log.warning("  *** [%s] %d posizioni con componente ripetuto nella distinta ESCLUSE da '%s'",
                        DUP_CHECK, len(dups), source_name)

    def sanitize(val):
        if val is None: return ""
        if isinstance(val, float) and math.isnan(val): return ""
        if isinstance(val, str) and val.strip() == "NaN": return ""
        return val

    buf = io.StringIO()
    writer = csv.writer(buf, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
    writer.writerow(cols)
    writer.writerows([tuple(sanitize(v) for v in row) for row in rows])
    return buf.getvalue().encode("utf-8")


def build_zip(conn, source_name, cols_map, excluded, header_pairs=None, drop_dups=False):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for table in RAW_TABLES:
            cols = cols_map.get(table)
            if not cols:
                log.warning("  SKIP raw.%s — tabella non trovata o senza colonne", table)
                continue
            csv_bytes = fetch_table_csv(conn, table, source_name, cols, excluded, header_pairs, drop_dups)
            n_rows = csv_bytes.count(b"\r\n") - 1
            if n_rows <= 0:
                log.info("  raw.%s: 0 righe per '%s' — skip", table, source_name)
                continue
            zf.writestr(f"{table}.csv", csv_bytes)
            log.info("  + raw.%s: %d righe", table, n_rows)
    buf.seek(0)
    return buf.read()


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    reset_discards(RAW_TABLES)
    conn = get_connection()
    try:
        if not table_exists(conn, "S_BOM_HEADER"):
            log.warning("raw.S_BOM_HEADER non trovata — export annullato.")
            return
        sources = get_distinct_sources(conn)
        if not sources:
            log.warning("Nessun _source trovato in raw.S_BOM_HEADER — nulla da esportare.")
            return
        cols_map = {}
        for table in RAW_TABLES:
            if table_exists(conn, table):
                cols = get_columns(conn, table)
                if cols:
                    cols_map[table] = cols
                else:
                    log.warning("  raw.%s — nessuna colonna, verra omessa.", table)
            else:
                log.warning("  raw.%s — tabella non trovata, verra omessa.", table)
        excluded = get_excluded_boms(conn)
        header_pairs = get_header_pairs(conn)
        with conn.cursor() as cur:
            drop_dups = exclusion_enabled(cur, DUP_CHECK)
        log.info("Sorgenti trovate: %s", sources)
        for source_name in sources:
            log.info("=== Generazione ZIP: %s ===", source_name)
            zip_bytes   = build_zip(conn, source_name, cols_map, excluded, header_pairs, drop_dups)
            output_path = output_zip_path(OUTPUT_DIR, source_name)
            with open(output_path, "wb") as f:
                f.write(zip_bytes)
            log.info("  checkmark  %s  (%.1f KB)", output_path, len(zip_bytes) / 1024)
        flush_discards()
    finally:
        conn.close()
    log.info("=== export_bom_zip completato ===")


if __name__ == "__main__":
    main()
