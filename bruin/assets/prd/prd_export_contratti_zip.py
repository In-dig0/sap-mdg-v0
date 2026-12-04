""" @bruin
name: prd.export_contratti_zip
type: python
description: >
  Genera l'archivio ZIP di output per i contratti di acquisto (flusso DM14_CONTRATTI).
  I CSV dei contratti sono caricati in raw con il suffisso #CONTRATTI (stessi nomi degli ordini
  DM27, struttura diversa); nello ZIP tornano con il nome originale:
    - S_EKKO#CONTRATTI     -> S_EKKO.csv     (testate, master)
    - S_EKPO#CONTRATTI     -> S_EKPO.csv     (posizioni)
    - S_EKKN#CONTRATTI     -> S_EKKN.csv     (imputazioni)
    - ZS_SCALES#CONTRATTI  -> ZS_SCALES.csv  (scaglioni)
  Fornitore: in S_EKKO il LIFNR(*) dell'ERP non è affidabile; viene riscritto con il BP SAP
  ottenuto dal codice fornitore del vecchio ERP in UNSEZ, come negli info record acquisti
  (BU_SORT1 dei BP fornitori ZBP/ZIC di ref.SAP_EXPORT_BUT000 o, per i fornitori 05a, REF_KUNNR
  tramite BU_SORT2). Se UNSEZ è vuoto o non ha un BP SAP, LIFNR(*) resta quello del file e il
  contratto è elencato in report/<nome ZIP>_fornitori_non_trascodificati.xlsx.
  Con l'opzione "codice BP originale" della pagina Gestione pipeline LIFNR(*) diventa il codice
  del vecchio ERP (UNSEZ).
  Con l'esclusione dall'output di CK538 attiva nel catalogo (default: attivata), le posizioni con
  materiale in stato 07 o 08 in SAP non sono esportate: righe di S_EKPO, S_EKKN e ZS_SCALES con
  lo stesso contratto e posizione, scritte in discarded/<tabella>#CONTRATTI_discarded.xlsx.
  Il CSV usa separatore ";" e non include colonne audit.
  Un ZIP separato per ogni valore distinto di _source.
  Output: /project/datalake/out_source_mdg/<_source>_MDGOUT_<YYYYMMDD_HHMI>.zip
depends:
  - stg.ck538_contratti_materiale_stato_sap
  - ingestion.ingest_zip_to_raw
  - ingestion.ingest_xlsx_to_ref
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
from prd_output_lib import output_zip_path, original_codes
from prd_export_inforecord_zip import get_lifnr_map
from prd_discard_lib import REPORT_DIR, write_xlsx, add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled, failing_keys

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG, OUT_MDG  # noqa: E402

OUTPUT_DIR   = OUT_MDG
AUDIT_COLS   = {"_source", "_loaded_at", "_status", "_zip_source", "_xlsx_source"}
TABLE_SUFFIX = "#CONTRATTI"                # suffisso delle tabelle raw (ingest_zip_to_raw)
ZIP_PREFIX   = "DM14_CONTRATTI"            # ZIP del flusso: CSV -> tabella raw con TABLE_SUFFIX
CSV_NAMES    = ["S_EKKO", "S_EKPO", "S_EKKN", "ZS_SCALES"]   # ordine nello ZIP
MASTER_CSV   = "S_EKKO"
LIFNR_COL    = "LIFNR(*)"
LEGACY_COL   = "UNSEZ"                     # codice fornitore del vecchio ERP
KEY_COL      = "LEGACY_NUMBER(k/*)"
# CK538: posizioni escluse; tabella -> colonne (contratto, posizione) confrontate con l'object_key
ITEM_CHECK   = "CK538"
ITEM_REASON  = "Posizione con materiale in stato 07 o 08 in SAP nella divisione (SAP_EXPORT_MARC.MMSTA)"
ITEM_KEY_COLS = {
    "S_EKPO":    ("LEGACY_NUMBER(k/*)", "EBELP(k/*)"),
    "S_EKKN":    ("LEGACY_NUMBER(k/*)", "ITEM_NO(k/*)"),
    "ZS_SCALES": ("ZZLEGACY_NUMBER(k)", "ZZITEM_NO(k/*)"),
}


def raw_table(csv_name):
    return csv_name + TABLE_SUFFIX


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


def sanitize(val):
    if val is None: return ""
    if isinstance(val, float) and math.isnan(val): return ""
    if isinstance(val, str) and val.strip() == "NaN": return ""
    return val


def transcode_supplier(cols, rows, supplier_map, keep_legacy, source_name, missing):
    """
    LIFNR(*) <- BP SAP del codice legacy UNSEZ (keep_legacy: <- UNSEZ stesso).
    missing riceve [contratto, LIFNR del file, UNSEZ, motivo] dei contratti non trascodificati.
    """
    if LIFNR_COL not in cols or LEGACY_COL not in cols:
        log.warning("  S_EKKO senza colonne %s/%s — LIFNR(*) non trascodificato", LIFNR_COL, LEGACY_COL)
        return rows
    li, ui = cols.index(LIFNR_COL), cols.index(LEGACY_COL)
    ki = cols.index(KEY_COL) if KEY_COL in cols else 0
    out, changed = [], 0
    for row in rows:
        legacy = (row[ui] or "").strip()
        new = legacy if keep_legacy else supplier_map.get(legacy)
        if new:
            if new != row[li]:
                row = list(row)
                row[li], changed = new, changed + 1
        else:
            missing.append([row[ki], row[li], legacy,
                            "UNSEZ vuoto" if not legacy else "Nessun BP SAP con BU_SORT1 = UNSEZ"])
        out.append(row)
    log.info("  [TRASCODIFICA] S_EKKO: LIFNR(*) %s su %d contratti ('%s')",
             "sostituito con UNSEZ (codice BP originale)" if keep_legacy else "sostituito con il BP SAP di UNSEZ",
             changed, source_name)
    return out


def report_path(source_name):
    return os.path.join(REPORT_DIR, f"{os.path.splitext(source_name)[0]}_fornitori_non_trascodificati.xlsx")


def write_report(source_name, missing):
    """report/<ZIP>_fornitori_non_trascodificati.xlsx: contratti con LIFNR(*) lasciato com'è."""
    path = report_path(source_name)
    if not missing:
        if os.path.exists(path):
            os.remove(path)
        return
    os.makedirs(REPORT_DIR, exist_ok=True)
    write_xlsx(path, [("non_trascodificati", ["CONTRATTO", "LIFNR_FILE", "UNSEZ", "MOTIVO"], sorted(missing))])
    log.warning("  [TRASCODIFICA] %d contratti con LIFNR(*) non trascodificato (lasciato quello del file): %s",
                len(missing), path)


def get_excluded_items(cur) -> set:
    """CK538: (contratto, posizione) da non esportare; vuoto se l'esclusione non è attiva."""
    if not exclusion_enabled(cur, ITEM_CHECK):
        return set()
    items = {tuple(k.split("|", 1)) for k in failing_keys(cur, ITEM_CHECK) if "|" in k}
    if items:
        log.warning("  *** [%s] %d posizioni di contratto ESCLUSE: %s", ITEM_CHECK, len(items), ITEM_REASON)
    return items


def drop_excluded_items(csv_name, cols, rows, excluded, source_name):
    """Toglie le righe delle posizioni escluse da CK538 e le scrive negli scarti."""
    key_cols = ITEM_KEY_COLS.get(csv_name)
    if not excluded or not key_cols or not all(c in cols for c in key_cols):
        return rows
    ci, pi = (cols.index(c) for c in key_cols)
    is_out = lambda r: ((r[ci] or "").strip(), (r[pi] or "").strip()) in excluded
    out = [r for r in rows if is_out(r)]
    if out:
        add_discards(raw_table(csv_name), cols, out, ITEM_CHECK, ITEM_REASON)
        log.warning("  *** [%s] %s: %d righe escluse ('%s')", ITEM_CHECK, csv_name, len(out), source_name)
    return [r for r in rows if not is_out(r)]


def build_zip(cur, source_name, cols_map, supplier_map, keep_legacy, missing, excluded=frozenset()) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for csv_name, cols in cols_map.items():
            cur.execute(f'SELECT {", ".join(q(c) for c in cols)} FROM raw.{q(raw_table(csv_name))} '
                        'WHERE "_source" = %s ORDER BY 1', (source_name,))
            rows = cur.fetchall()
            if csv_name == MASTER_CSV and (supplier_map or keep_legacy):
                rows = transcode_supplier(cols, rows, supplier_map, keep_legacy, source_name, missing)
            rows = drop_excluded_items(csv_name, cols, rows, excluded, source_name)
            if not rows:
                continue
            out = io.StringIO()
            writer = csv.writer(out, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
            writer.writerow(cols)
            writer.writerows([tuple(sanitize(v) for v in row) for row in rows])
            zf.writestr(f"{csv_name}.csv", out.getvalue().encode("utf-8"))
            log.info("  + raw.%s: %d righe", raw_table(csv_name), len(rows))
    return buf.getvalue()


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    reset_discards([raw_table(t) for t in ITEM_KEY_COLS])
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            if not table_exists(cur, "raw", raw_table(MASTER_CSV)):
                log.warning("raw.%s non trovata — export annullato.", raw_table(MASTER_CSV))
                return
            cols_map = {}
            for csv_name in CSV_NAMES:
                if table_exists(cur, "raw", raw_table(csv_name)):
                    cols_map[csv_name] = get_columns(cur, raw_table(csv_name))
                else:
                    log.warning("  raw.%s — tabella non trovata, verrà omessa.", raw_table(csv_name))
            cur.execute(f'SELECT DISTINCT "_source" FROM raw.{q(raw_table(MASTER_CSV))} '
                        'WHERE "_source" IS NOT NULL ORDER BY 1')
            sources = [r[0] for r in cur.fetchall()]
            if not sources:
                log.info("Nessun contratto in raw.%s — nulla da esportare.", raw_table(MASTER_CSV))
                return
            keep_legacy = original_codes()
            supplier_map = {}
            if not keep_legacy:
                if table_exists(cur, "ref", "SAP_EXPORT_BUT000"):
                    supplier_map = get_lifnr_map(conn)
                else:
                    log.warning("  ref.SAP_EXPORT_BUT000 non caricata — LIFNR(*) non trascodificato")
            excluded = get_excluded_items(cur)
            for source_name in sources:
                log.info("=== Generazione ZIP: %s ===", source_name)
                missing = []
                zip_bytes = build_zip(cur, source_name, cols_map, supplier_map, keep_legacy, missing, excluded)
                write_report(source_name, missing)
                output_path = output_zip_path(OUTPUT_DIR, source_name)
                with open(output_path, "wb") as f:
                    f.write(zip_bytes)
                log.info("  ✓  %s  (%.1f KB)", output_path, len(zip_bytes) / 1024)
            flush_discards()
    finally:
        conn.close()
    log.info("=== export_contratti_zip completato ===")


if __name__ == "__main__":
    main()
