""" @bruin
name: prd.export_stock_logico_zip
type: python
description: >
  Genera lo ZIP per SAP delle giacenze logiche (DM23-STOCK-LOGICO) con gli stessi CSV dell'ERP: S_MARA (testate
  dei documenti) e S_MARD (posizioni), da raw."S_MARA#LOGICO" e raw."S_MARD#LOGICO". Stesse colonne, valori
  senza spazi iniziali e finali, LIFNR trascodificato nel BP SAP (con l'opzione del run "Codice BP originale"
  resta il codice del vecchio ERP).
  Le posizioni che non superano un controllo con il flag "Escludi dall'output" attivo non sono esportate e vanno in
  discarded/S_MARD_LOGICO_discarded.xlsx con tutti i motivi: CK576 materiale non in SAP, CK577 partita di un
  materiale non gestito a partita, CK578 fornitore senza BP, CK579 partita mancante. Se tutte le posizioni di un
  documento sono escluse lo è anche la testata (S_MARA_LOGICO_discarded.xlsx). Le posizioni rimaste non sono
  rinumerate. Controlli ed export usano la stessa query (ck_query_lib.logic_rows_sql).
  Output: out_source_mdg/DM23-STOCK-LOGICO_MDGOUT_<YYYYMMDD_HHMI>.zip
depends:
  - ingestion.ingest_zip_to_raw
  - ingestion.ingest_xlsx_to_ref
@bruin """

import os
import io
import csv
import zipfile
import logging
import sys
import psycopg2

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "stg"))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from ck_query_lib import LOGIC_CHECKS, LOGIC_HEADER, LOGIC_ITEM, logic_rows_sql, q, table_exists
from prd_discard_lib import add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled
from prd_output_lib import original_codes, output_zip_path, remove_previous_zips
from mdg_env import DB_CONFIG, OUT_MDG  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

OUTPUT_DIR   = OUT_MDG
ZIP_PREFIX   = "DM23-STOCK-LOGICO"   # ZIP del flusso: CSV -> tabella raw con TABLE_SUFFIX
TABLE_SUFFIX = "#LOGICO"             # suffisso delle tabelle raw (ingest_zip_to_raw.ZIP_TABLE_SUFFIX)
ZIP_NAME     = f"{ZIP_PREFIX}.zip"
DOC_COL, SUPPLIER_COL = "MBLNR(k/*)", "LIFNR"
AUDIT_COLS   = {"_source", "_loaded_at"}


def get_columns(cur, table: str) -> list:
    cur.execute("""SELECT column_name FROM information_schema.columns
                   WHERE table_schema = 'raw' AND table_name = %s ORDER BY ordinal_position""", (table,))
    return [c for c, in cur.fetchall() if c not in AUDIT_COLS]


def clean(row) -> tuple:
    return tuple((v or "").strip() for v in row)


def split_items(cur, cols: list, checks: list, legacy_codes: bool) -> tuple[list, dict]:
    """(posizioni da esportare con il BP SAP, {controlli: {riga: motivo}}); gli scarti hanno i codici originali."""
    cur.execute(f"""SELECT s.bp, {", ".join("s." + c.lower() for c in LOGIC_CHECKS)}, {", ".join("r." + q(c) for c in cols)}
                    FROM ({logic_rows_sql(cur)}) s JOIN raw.{q(LOGIC_ITEM)} r ON r.ctid = s.rid
                    ORDER BY r."_source", s.rid""")
    kept, dropped, n, lifnr = [], {}, 1 + len(LOGIC_CHECKS), cols.index(SUPPLIER_COL)
    for rec in cur.fetchall():
        bp, row = rec[0], clean(rec[n:])
        hits = [(c, m) for c, m in zip(LOGIC_CHECKS, rec[1:n]) if m and c in checks]
        if hits:
            dropped.setdefault(", ".join(c for c, _ in hits), {})[row] = "; ".join(m for _, m in hits)
        else:
            kept.append(row[:lifnr] + (bp,) + row[lifnr + 1:] if bp and not legacy_codes else row)
    return kept, dropped


def csv_bytes(cols: list, rows: list) -> bytes:
    text = io.StringIO()
    writer = csv.writer(text, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
    writer.writerow(cols)
    writer.writerows(rows)
    return text.getvalue().encode("utf-8")


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    # Rimossi a ogni run: se oggi mancano i dati non deve restare il file di un run precedente
    remove_previous_zips(OUTPUT_DIR, ZIP_NAME)
    reset_discards([LOGIC_HEADER, LOGIC_ITEM])
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            if not (table_exists(cur, "raw", LOGIC_HEADER) and table_exists(cur, "raw", LOGIC_ITEM)):
                log.info("Giacenze logiche non presenti — %s non generato.", ZIP_NAME)
                return
            checks = [c for c in LOGIC_CHECKS if exclusion_enabled(cur, c)]
            head_cols, item_cols = get_columns(cur, LOGIC_HEADER), get_columns(cur, LOGIC_ITEM)
            items, dropped = split_items(cur, item_cols, checks, original_codes())
            cur.execute(f'SELECT {", ".join(q(c) for c in head_cols)} FROM raw.{q(LOGIC_HEADER)} ORDER BY "_source", ctid')
            headers = [clean(r) for r in cur.fetchall()]
    finally:
        conn.close()

    for check_ids, rows in sorted(dropped.items()):
        add_discards(LOGIC_ITEM, item_cols, list(rows), check_ids, rows.get)
    kept_docs = {r[item_cols.index(DOC_COL)] for r in items}
    doc = head_cols.index(DOC_COL)
    add_discards(LOGIC_HEADER, head_cols, [h for h in headers if h[doc] not in kept_docs], "",
                 "Documento senza posizioni da esportare (assenti o tutte escluse)")
    headers = [h for h in headers if h[doc] in kept_docs]
    flush_discards()
    n_dropped = sum(map(len, dropped.values()))
    if not items:
        log.warning("  ✗  nessuna posizione da esportare (%d escluse) — %s non generato", n_dropped, ZIP_NAME)
        return
    path = output_zip_path(OUTPUT_DIR, ZIP_NAME)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{LOGIC_HEADER.removesuffix(TABLE_SUFFIX)}.csv", csv_bytes(head_cols, headers))
        zf.writestr(f"{LOGIC_ITEM.removesuffix(TABLE_SUFFIX)}.csv", csv_bytes(item_cols, items))
    log.info("  ✓  %s  (%d documenti, %d posizioni, %d posizioni escluse)", path, len(headers), len(items), n_dropped)


if __name__ == "__main__":
    main()
