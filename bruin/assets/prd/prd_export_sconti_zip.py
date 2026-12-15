""" @bruin
name: prd.export_sconti_zip
type: python
description: >
  Genera l'archivio ZIP di output per gli sconti cliente (condizione ZSPT: ZSPT_BO.zip con ZSPT_BO.csv e
  ZSPT_FA.zip con ZSPT_FA.csv; tabelle raw in ck_query_lib.DISCOUNT_TABLES): il CSV in ingresso, stesse
  colonne, stessa intestazione e stesso ordine, con il conto cliente (Customer) e il destinatario merci
  (ShipToParty) trascodificati nel BP SAP con SAP_EXPORT_BUT000 (BU_SORT2 = codice cliente); con
  l'opzione "Codice BP originale" restano i codici del file.
  Righe non esportate, in discarded/<tabella>_discarded.xlsx con controllo e motivo (CK546, sempre):
  conto cliente e destinatario merci entrambi vuoti, oppure un codice valorizzato senza un unico BP SAP.
  CK548 (sconto vuoto, non numerico o non negativo): righe escluse solo con il controllo attivo e il
  flag "Escludi dall'output" attivo nel catalogo (default: attivato).
  CK547 (stesso sconto con valori diversi tra i file) è solo una segnalazione. Le colonne senza nome dell'intestazione (separatore finale) restano senza nome.
  Il CSV usa separatore ";" e non include colonne audit.
  Un ZIP separato per ogni valore distinto di _source; se non resta nessuna riga lo ZIP non è generato.
  Le stesse righe anche nel modello di importazione SAP Modello_ZSPT.xlsx (in_source_template), in
  out_source_mdg/excel/<tabella>_MDGOUT_<YYYYMMDD_HHMI>.xlsx, con i valori sotto le colonne giuste
  (intestazione senza ETag riallineata); senza modello l'Excel non è generato.
  Output: /project/datalake/out_source_mdg/<_source>_MDGOUT_<YYYYMMDD_HHMI>.zip
depends:
  - ingestion.ingest_xlsx_to_ref
  - stg.ck546_sconti_cliente_in_sap
  - stg.ck547_sconti_valore_diverso
  - stg.ck548_sconti_segno
@bruin """

import os
import io
import csv
import re
import zipfile
import logging
import math
import sys
import psycopg2

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "stg"))
from prd_output_lib import output_zip_path, original_codes
from prd_discard_lib import add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled
from ck_query_lib import DISCOUNT_TABLES, DISCOUNT_KEY_COLS, DISCOUNT_PARTNERS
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
ORDER_COL  = "ConditionRecord"
CUST_CHECK = "CK546"
# Controlli con esclusione dall'output facoltativa (flag del catalogo)
CHECKS     = ["CK548"]
UNNAMED    = re.compile(r"^Unnamed: \d+$")   # colonna senza nome nell'intestazione (pandas)


def q(name):
    return '"' + name.replace('"', '""') + '"'


def table_exists(cur, schema, table):
    cur.execute("SELECT to_regclass(%s)", (f"{schema}.{q(table)}",))
    return cur.fetchone()[0] is not None


def get_columns(cur, table):
    cur.execute("""
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'raw' AND table_name = %s
        ORDER BY ordinal_position
    """, (table,))
    return [r[0] for r in cur.fetchall() if r[0] not in AUDIT_COLS]


def get_bp_by_sort2(cur) -> dict:
    """Codice cliente (BU_SORT2) -> BP SAP; i codici con più BP sono ambigui e restano fuori."""
    if not table_exists(cur, "ref", "SAP_EXPORT_BUT000"):
        log.warning("  ref.SAP_EXPORT_BUT000 non caricata — nessun cliente trascodificabile")
        return {}
    cur.execute("""
        SELECT TRIM("BU_SORT2"), MIN(TRIM("PARTNER")), COUNT(DISTINCT TRIM("PARTNER"))
        FROM ref."SAP_EXPORT_BUT000" WHERE COALESCE(TRIM("BU_SORT2"), '') <> '' GROUP BY 1
    """)
    return {sort2: partner for sort2, partner, n in cur.fetchall() if n == 1}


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
        log.info("  [%s] %d sconti segnalati, esclusi dall'output", check_id, len(rows))
    return excluded


def sanitize(val):
    if val is None: return ""
    if isinstance(val, float) and math.isnan(val): return ""
    if isinstance(val, str) and val.strip() == "NaN": return ""
    return val


def transcode(row, idx, bp_map, keep_legacy):
    """(riga trascodificata, None) oppure (None, motivo dello scarto CK546)."""
    codes = {col: (row[i] or "").strip() for col, i in idx.items()}
    if not any(codes.values()):
        return None, "Conto cliente (Customer) e destinatario merci (ShipToParty) vuoti"
    new = list(row)
    for col, code in codes.items():
        if not code or keep_legacy:
            continue
        bp = bp_map.get(code)
        if not bp:
            return None, (f"{DISCOUNT_PARTNERS[col].capitalize()} ({col}) [{code}] senza un unico BP SAP "
                          "(BU_SORT2 in SAP_EXPORT_BUT000)")
        new[idx[col]] = bp
    return tuple(new), None


def build_zip(cur, table, source_name, cols, bp_map, keep_legacy, excluded=None) -> tuple[bytes, int]:
    # ordine del file in ingresso: numero progressivo del record di condizione ($$00000001, ...)
    order = ", ".join(q(c) for c in [ORDER_COL] + DISCOUNT_KEY_COLS if c in cols) or "1"
    cur.execute(f'SELECT {", ".join(q(c) for c in cols)} FROM raw.{q(table)} WHERE "_source" = %s ORDER BY {order}',
                (source_name,))
    rows = cur.fetchall()
    idx = {c: cols.index(c) for c in DISCOUNT_PARTNERS if c in cols}
    key_idx = [cols.index(c) for c in DISCOUNT_KEY_COLS]
    excluded = excluded or {}

    kept, dropped, reasons, by_check = [], [], {}, {}
    for row in rows:
        hit = excluded.get((table, "|".join((row[i] or "").strip() for i in key_idx)))
        if hit:
            by_check.setdefault(hit[0], []).append(row)
            reasons[id(row)] = hit[1]
            continue
        new, reason = transcode(row, idx, bp_map, keep_legacy)
        if new is None:
            dropped.append(row)
            reasons[id(row)] = reason
        else:
            kept.append(new)
    if dropped:
        add_discards(table, cols, dropped, CUST_CHECK, lambda row: reasons[id(row)])
    for check_id, discarded in by_check.items():
        add_discards(table, cols, discarded, check_id, lambda row: reasons[id(row)])

    out = io.StringIO()
    writer = csv.writer(out, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
    writer.writerow(["" if UNNAMED.match(c) else c for c in cols])
    data = [tuple(sanitize(v) for v in row) for row in kept]
    writer.writerows(data)
    # stesse righe nel modello di importazione SAP (out_source_mdg/excel), se in in_source_template;
    # l'intestazione senza ETag è riallineata (prd_sap_template_lib.align_missing_etag)
    write_condition_xlsx(condition_type(cols, data, "ZSPT"), table, cols, data)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{table}.csv", out.getvalue().encode("utf-8"))
    log.info("  + raw.%s: %d righe esportate (%s), %d escluse da %s, %d escluse dai controlli %s", table,
             len(kept), "codici del file" if keep_legacy else "clienti trascodificati nel BP SAP", len(dropped),
             CUST_CHECK, sum(len(v) for v in by_check.values()), ", ".join(CHECKS))
    return buf.getvalue(), len(kept)


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    reset_discards(DISCOUNT_TABLES)
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            tables = [t for t in DISCOUNT_TABLES if table_exists(cur, "raw", t)]
            if not tables:
                log.info("Nessun file di sconti cliente in raw (%s) — nulla da esportare.", ", ".join(DISCOUNT_TABLES))
                return
            keep_legacy = original_codes()
            bp_map = {} if keep_legacy else get_bp_by_sort2(cur)
            excluded = get_excluded(cur)
            for table in tables:
                cols = get_columns(cur, table)
                cur.execute(f'SELECT DISTINCT "_source" FROM raw.{q(table)} WHERE "_source" IS NOT NULL ORDER BY 1')
                for (source_name,) in cur.fetchall():
                    log.info("=== Generazione ZIP: %s ===", source_name)
                    zip_bytes, n_rows = build_zip(cur, table, source_name, cols, bp_map, keep_legacy, excluded)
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
    log.info("=== export_sconti_zip completato ===")


if __name__ == "__main__":
    main()
