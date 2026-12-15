""" @bruin
name: prd.export_sconti_zspg_zspp_zip
type: python
description: >
  Genera gli archivi ZIP di output per gli sconti ZSPG (cliente / gruppo prezzi materiale) e ZSPP
  (cliente / materiale), da ZSPG_ZSPP_BO.zip e ZSPG_ZSPP_FA.zip (CSV dello stesso nome; tabelle raw in
  ck_query_lib.COND_TABLES): un file per tipo condizione, ZSPG_BO / ZSPP_BO / ZSPG_FA / ZSPP_FA
  (ZIP con il CSV dello stesso nome), stesse colonne del file in ingresso, ordinato per ConditionRecord
  (testata e poi scaglioni).
  Conto cliente (Customer) e destinatario merci (ShipToParty) trascodificati nel BP SAP con
  SAP_EXPORT_BUT000 (BU_SORT2 = codice cliente; codici con più BP non trascodificati); con l'opzione
  "Codice BP originale" restano i codici del file, così come i codici senza BP se CK549 non esclude.
  Condizioni escluse, con tutte le righe di scaglione, solo con il controllo attivo e il flag
  "Escludi dall'output" attivo nel catalogo (default: attivato), in discarded/<tabella>_discarded.xlsx
  con controllo e motivo:
    - CK549: cliente / destinatario merci vuoto o senza un unico BP SAP;
    - CK550: ZSPP, area vendite non aperta per il materiale in SAP_EXPORT_MVKE;
    - CK551: ZSPG, gruppo prezzi materiale non presente in SAP_EXPORT_T178;
    - CK552: sconto (o scaglione) positivo o non numerico.
  CK553 (stessa condizione con valori diversi tra Bologna e Faenza) è solo una segnalazione.
  Il CSV usa separatore ";" e non include colonne audit; se non resta nessuna riga lo ZIP non è generato.
  Le stesse righe anche nei modelli di importazione SAP Modello_ZSPG.xlsx e Modello_ZSPP.xlsx
  (in_source_template), in out_source_mdg/excel/<ZSPG|ZSPP>_<BO|FA>_MDGOUT_<YYYYMMDD_HHMI>.xlsx
  (prd_sap_template_lib); senza modello l'Excel non è generato.
  Output: /project/datalake/out_source_mdg/<ZSPG|ZSPP>_<BO|FA>_MDGOUT_<YYYYMMDD_HHMI>.zip
depends:
  - ingestion.ingest_xlsx_to_ref
  - stg.ck549_zspg_zspp_cliente_in_sap
  - stg.ck550_zspp_area_vendite_materiale
  - stg.ck551_zspg_gruppo_prezzi
  - stg.ck552_zspg_zspp_sconto_positivo
  - stg.ck553_zspg_zspp_valore_diverso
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
from prd_output_lib import output_zip_path, original_codes
from prd_discard_lib import add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled
from ck_query_lib import (COND_TABLES, COND_TYPES, COND_KEY_COLS, COND_IS_SCALE, COND_RECORD,
                          DISC_TYPE, DISCOUNT_PARTNERS)
from prd_sap_template_lib import write_condition_xlsx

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
CHECKS     = ["CK549", "CK550", "CK551", "CK552"]
FILE_PREFIX = "ZSPG_ZSPP"     # ZSPG_ZSPP_BO.zip -> ZSPG_BO.zip e ZSPP_BO.zip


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


def output_name(name: str, ctype: str) -> str:
    """ZSPG_ZSPP_BO(.zip/.csv) -> ZSPG_BO / ZSPP_BO (stessa estensione)."""
    return name.replace(FILE_PREFIX, ctype, 1) if name.startswith(FILE_PREFIX) else f"{ctype}_{name}"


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
    """(tabella, object_key) -> (controllo, messaggio) delle condizioni da escludere (primo controllo che le segnala)."""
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
        log.info("  [%s] %d condizioni segnalate, escluse dall'output", check_id, len(rows))
    return excluded


def sanitize(val):
    if val is None: return ""
    if isinstance(val, float) and math.isnan(val): return ""
    if isinstance(val, str) and val.strip() == "NaN": return ""
    return val


def build_zip(cur, table, source_name, ctype, cols, excluded, bp_map, keep_legacy) -> tuple[bytes, int]:
    order = ", ".join([q(COND_RECORD), f"COALESCE(TRIM({q(COND_IS_SCALE)}), '') = 'X'",
                       "CASE WHEN TRIM(\"ConditionScaleQuantity\") ~ '^[0-9]+(\\.[0-9]+)?$' "
                       "THEN TRIM(\"ConditionScaleQuantity\")::numeric END"])
    cur.execute(f'SELECT {", ".join(q(c) for c in cols)} FROM raw.{q(table)} '
                f'WHERE "_source" = %s AND TRIM({q(DISC_TYPE)}) = %s ORDER BY {order}', (source_name, ctype))
    rows = cur.fetchall()
    key_idx = [cols.index(c) for c in COND_KEY_COLS]
    partner_idx = [cols.index(c) for c in DISCOUNT_PARTNERS]
    row_key = lambda row: (table, "|".join((row[i] or "").strip() for i in key_idx))

    kept, dropped, n_trans = [], {}, 0
    for row in rows:
        hit = excluded.get(row_key(row))
        if hit:
            dropped.setdefault(hit[0], []).append(row)
            continue
        new = list(row)
        if not keep_legacy:
            for i in partner_idx:
                bp = bp_map.get((row[i] or "").strip())
                if bp:
                    new[i] = bp
                    n_trans += 1
        kept.append(new)
    for check_id, discarded in dropped.items():
        add_discards(table, cols, discarded, check_id, lambda row: excluded[row_key(row)][1])

    csv_name = output_name(table, ctype) + ".csv"
    out = io.StringIO()
    writer = csv.writer(out, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
    writer.writerow(cols)
    data = [tuple(sanitize(v) for v in row) for row in kept]
    writer.writerows(data)
    # stesse righe nel modello di importazione SAP Modello_<ZSPG|ZSPP>.xlsx (out_source_mdg/excel)
    write_condition_xlsx(ctype, output_name(table, ctype), cols, data)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(csv_name, out.getvalue().encode("utf-8"))
    log.info("  + %s: %d righe esportate (%d codici trascodificati nel BP SAP%s), %d escluse dai controlli",
             csv_name, len(kept), n_trans, ", opzione codice originale" if keep_legacy else "",
             len(rows) - len(kept))
    return buf.getvalue(), len(kept)


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    reset_discards(COND_TABLES)
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            tables = [t for t in COND_TABLES if table_exists(cur, "raw", t)]
            if not tables:
                log.info("Nessun file ZSPG / ZSPP in raw (%s) — nulla da esportare.", ", ".join(COND_TABLES))
                return
            keep_legacy = original_codes()
            bp_map = {} if keep_legacy else get_bp_by_sort2(cur)
            excluded = get_excluded(cur)
            for table in tables:
                cols = get_columns(cur, table)
                cur.execute(f'SELECT DISTINCT "_source" FROM raw.{q(table)} WHERE "_source" IS NOT NULL ORDER BY 1')
                for (source_name,) in cur.fetchall():
                    for ctype in COND_TYPES:
                        target = output_name(source_name, ctype)
                        log.info("=== Generazione ZIP: %s (%s) ===", target, source_name)
                        zip_bytes, n_rows = build_zip(cur, table, source_name, ctype, cols, excluded, bp_map,
                                                      keep_legacy)
                        output_path = output_zip_path(OUTPUT_DIR, target)
                        if n_rows == 0:
                            log.warning("  ✗  %s: nessuna riga da esportare — ZIP non generato", target)
                            continue
                        with open(output_path, "wb") as f:
                            f.write(zip_bytes)
                        log.info("  ✓  %s  (%.1f KB)", output_path, len(zip_bytes) / 1024)
            flush_discards()
    finally:
        conn.close()
    log.info("=== export_sconti_zspg_zspp_zip completato ===")


if __name__ == "__main__":
    main()
