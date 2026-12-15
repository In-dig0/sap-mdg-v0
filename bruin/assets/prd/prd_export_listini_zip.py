""" @bruin
name: prd.export_listini_zip
type: python
description: >
  Genera l'archivio ZIP di output per i listini di vendita (condizioni di prezzo: ZPLT_BO.zip con
  ZPLT_BO.csv e ZPLT_FA.zip con ZPLT_FA.csv; tabelle raw in ck_query_lib.PRICE_TABLES): il CSV in ingresso, stesse colonne e
  stesso ordine, senza le righe escluse dai controlli.
  Le righe segnalate da un controllo sui listini attivo e con l'esclusione dall'output attiva nel
  catalogo non sono esportate e finiscono in discarded/<tabella>_discarded.xlsx con controllo e
  motivo (default: esclusione attivata):
    - CK541: materiale non presente in SAP (SAP_EXPORT_MARA);
    - CK542: area vendite del prezzo non aperta per il materiale in SAP (SAP_EXPORT_MVKE);
    - CK543: unità di misura del prezzo vuota o diversa dall'unità base del materiale in SAP;
    - CK544: importo del prezzo vuoto, non numerico, zero o negativo.
  Il CSV usa separatore ";" e non include colonne audit.
  Un ZIP separato per ogni valore distinto di _source; se non resta nessuna riga lo ZIP non è generato.
  Le stesse righe anche nel modello di importazione SAP Modello_ZPLT.xlsx (in_source_template), in
  out_source_mdg/excel/<tabella>_MDGOUT_<YYYYMMDD_HHMI>.xlsx (prd_sap_template_lib); senza modello
  l'Excel non è generato.
  Output: /project/datalake/out_source_mdg/<_source>_MDGOUT_<YYYYMMDD_HHMI>.zip
depends:
  - stg.ck541_listini_materiale_in_sap
  - stg.ck542_listini_area_vendite_materiale
  - stg.ck543_listini_unita_misura
  - stg.ck544_listini_importo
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
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "stg"))
from prd_output_lib import output_zip_path
from prd_discard_lib import add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled
from ck_query_lib import PRICE_TABLES, PRICE_KEY_COLS
from prd_sap_template_lib import write_condition_xlsx, condition_type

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
# Controlli con esclusione dall'output, nell'ordine in cui è attribuito il motivo
CHECKS     = ["CK541", "CK542", "CK543", "CK544"]
ORDER_COL  = "ConditionRecord"


def q(name):
    return '"' + name.replace('"', '""') + '"'


def table_exists(cur, table):
    cur.execute("SELECT to_regclass(%s)", (f"raw.{q(table)}",))
    return cur.fetchone()[0] is not None


def get_columns(cur, table):
    cur.execute("""
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'raw' AND table_name = %s
        ORDER BY ordinal_position
    """, (table,))
    return [r[0] for r in cur.fetchall() if r[0] not in AUDIT_COLS]


def get_excluded(cur) -> dict:
    """(tabella, object_key) -> (controllo, messaggio) delle righe da escludere (primo controllo che le segnala)."""
    excluded = {}
    for check_id in CHECKS:
        if not exclusion_enabled(cur, check_id):
            continue
        cur.execute("""
            SELECT source_table, object_key, MIN(message) FROM stg.check_results
            WHERE check_id = %s AND status <> 'Ok'
              AND run_id = (SELECT MAX(run_id) FROM stg.check_results WHERE check_id = %s)
            GROUP BY source_table, object_key
        """, (check_id, check_id))
        rows = cur.fetchall()
        for table, key, message in rows:
            excluded.setdefault((table, key), (check_id, message))
        log.info("  [%s] %d prezzi segnalati, esclusi dall'output", check_id, len(rows))
    return excluded


def sanitize(val):
    if val is None: return ""
    if isinstance(val, float) and math.isnan(val): return ""
    if isinstance(val, str) and val.strip() == "NaN": return ""
    return val


def build_zip(cur, table, source_name, cols, excluded) -> tuple[bytes, int]:
    # ordine del file in ingresso: numero progressivo del record di condizione ($$00000001, ...)
    order = ", ".join(q(c) for c in [ORDER_COL] + PRICE_KEY_COLS if c in cols) or "1"
    cur.execute(f'SELECT {", ".join(q(c) for c in cols)} FROM raw.{q(table)} WHERE "_source" = %s ORDER BY {order}',
                (source_name,))
    rows = cur.fetchall()
    key_idx = [cols.index(c) for c in PRICE_KEY_COLS]
    row_key = lambda row: (table, "|".join((row[i] or "").strip() for i in key_idx))

    kept, dropped = [], {}
    for row in rows:
        hit = excluded.get(row_key(row))
        if hit:
            dropped.setdefault(hit[0], []).append(row)
        else:
            kept.append(row)
    for check_id, discarded in dropped.items():
        add_discards(table, cols, discarded, check_id, lambda row: excluded[row_key(row)][1])

    out = io.StringIO()
    writer = csv.writer(out, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
    writer.writerow(cols)
    data = [tuple(sanitize(v) for v in row) for row in kept]
    writer.writerows(data)
    # stesse righe nel modello di importazione SAP (out_source_mdg/excel), se in in_source_template
    write_condition_xlsx(condition_type(cols, data, "ZPLT"), table, cols, data)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{table}.csv", out.getvalue().encode("utf-8"))
    log.info("  + raw.%s: %d righe esportate, %d escluse dai controlli", table, len(kept), len(rows) - len(kept))
    return buf.getvalue(), len(kept)


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    reset_discards(PRICE_TABLES)
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            tables = [t for t in PRICE_TABLES if table_exists(cur, t)]
            if not tables:
                log.info("Nessun listino di vendita in raw (%s) — nulla da esportare.", ", ".join(PRICE_TABLES))
                return
            excluded = get_excluded(cur)
            for table in tables:
                cols = get_columns(cur, table)
                cur.execute(f'SELECT DISTINCT "_source" FROM raw.{q(table)} WHERE "_source" IS NOT NULL ORDER BY 1')
                for (source_name,) in cur.fetchall():
                    log.info("=== Generazione ZIP: %s ===", source_name)
                    zip_bytes, n_rows = build_zip(cur, table, source_name, cols, excluded)
                    output_path = output_zip_path(OUTPUT_DIR, source_name)
                    if n_rows == 0:
                        log.warning("  ✗  %s: nessuna riga da esportare — ZIP non generato", source_name)
                        continue
                    with open(output_path, "wb") as f:
                        f.write(zip_bytes)
                    log.info("  ✓  %s  (%.1f KB)", output_path, len(zip_bytes) / 1024)
            flush_discards()
    finally:
        conn.close()
    log.info("=== export_listini_zip completato ===")


if __name__ == "__main__":
    main()
