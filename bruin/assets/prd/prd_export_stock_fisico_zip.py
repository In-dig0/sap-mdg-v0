""" @bruin
name: prd.export_stock_fisico_zip
type: python
description: >
  Genera lo ZIP per SAP delle giacenze fisiche per ubicazione (DM22_STOCK-FISICO) con gli stessi CSV
  dell'ERP: UBICAZIONI-B (Sala Bolognese) e UBICAZIONI-F (Faenza), stesse colonne e stesso ordine, senza
  gli spazi iniziali e finali dei valori.
  Le righe che non superano un controllo con il flag "Escludi dall'output" attivo non sono esportate e vanno
  in discarded/<CSV>_discarded.xlsx con tutti i motivi: CK573 ubicazione non in SAP, CK574 partita indicata per un
  materiale non gestito a partita, CK575 partita mancante, CK580 materiale non in SAP. I controlli e l'export usano la stessa query
  (ck_query_lib.stock_rows_sql).
  Output: out_source_mdg/DM22_STOCK-FISICO_MDGOUT_<YYYYMMDD_HHMI>.zip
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
from ck_query_lib import STOCK_CHECKS, STOCK_TABLES, q, stock_rows_sql, stock_tables
from prd_discard_lib import add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled
from prd_output_lib import output_zip_path, remove_previous_zips
from mdg_env import DB_CONFIG, OUT_MDG  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

OUTPUT_DIR = OUT_MDG
ZIP_NAME   = "DM22_STOCK-FISICO.zip"
AUDIT_COLS = {"_source", "_loaded_at"}


def get_columns(cur, table: str) -> list:
    cur.execute("""SELECT column_name FROM information_schema.columns
                   WHERE table_schema = 'raw' AND table_name = %s ORDER BY ordinal_position""", (table,))
    return [c for c, in cur.fetchall() if c not in AUDIT_COLS]


def split_rows(cur, table: str, cols: list, checks: list) -> tuple[list, dict]:
    """(righe da esportare, {controlli: [(motivo, riga)]}) della tabella, valori senza spazi."""
    cur.execute(f"""SELECT {", ".join("s." + c.lower() for c in STOCK_CHECKS)}, {", ".join("r." + q(c) for c in cols)}
                    FROM ({stock_rows_sql(cur, table)}) s JOIN raw.{q(table)} r ON r.ctid = s.rid
                    ORDER BY r."_source", s.rid""")
    kept, dropped, n = [], {}, len(STOCK_CHECKS)
    for rec in cur.fetchall():
        row = tuple((v or "").strip() for v in rec[n:])
        hits = [(c, m) for c, m in zip(STOCK_CHECKS, rec[:n]) if m and c in checks]
        if hits:
            dropped.setdefault(", ".join(c for c, _ in hits), []).append(("; ".join(m for _, m in hits), row))
        else:
            kept.append(row)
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
    reset_discards(list(STOCK_TABLES))
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            tables = stock_tables(cur)
            if not tables:
                log.info("Giacenze fisiche non presenti — %s non generato.", ZIP_NAME)
                return
            checks = [c for c in STOCK_CHECKS if exclusion_enabled(cur, c)]
            files = {}
            for table in tables:
                cols = get_columns(cur, table)
                kept, dropped = split_rows(cur, table, cols, checks)
                for check_ids, items in sorted(dropped.items()):
                    reasons = {row: reason for reason, row in items}
                    add_discards(table, cols, [row for _, row in items], check_ids, reasons.get)
                if kept:
                    files[f"{table}.csv"] = csv_bytes(cols, kept)
                log.info("  + raw.%s: %d righe esportate, %d escluse dai controlli", table, len(kept),
                         sum(map(len, dropped.values())))
    finally:
        conn.close()
    flush_discards()
    if not files:
        log.warning("  ✗  nessuna giacenza da esportare — %s non generato", ZIP_NAME)
        return
    path = output_zip_path(OUTPUT_DIR, ZIP_NAME)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in files.items():
            zf.writestr(name, data)
    log.info("  ✓  %s", path)


if __name__ == "__main__":
    main()
