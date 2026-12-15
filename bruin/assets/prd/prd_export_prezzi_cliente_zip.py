""" @bruin
name: prd.export_prezzi_cliente_zip
type: python
description: >
  Genera i file Excel per SAP dei prezzi cliente / materiale ZPPC, da ZPPC_BO.zip e ZPPC_FA.zip
  (articoli di Bologna e di Faenza, CSV dello stesso nome; tabelle raw in ck_query_lib.PPC_TABLES):
  ZPPC_BO / ZPPC_FA nel modello di importazione SAP Modello_ZPPC.xlsx (in_source_template;
  prd_sap_template_lib, con i valori riallineati alla colonna ETag del modello, assente nell'intestazione
  del file dell'ERP), ordinato per ConditionRecord (testata e poi scaglioni).
  Conto cliente (Customer) e destinatario merci (ShipToParty) trascodificati nel BP SAP con
  SAP_EXPORT_BUT000 (BU_SORT2 = codice cliente; codici con più BP non trascodificati); con l'opzione
  "Codice BP originale" restano i codici del file, così come i codici senza BP se CK554 non esclude.
  Condizioni escluse, con tutte le righe di scaglione, solo con il controllo attivo e il flag
  "Escludi dall'output" attivo nel catalogo (default: attivato), in discarded/<tabella>_discarded.xlsx
  con controllo e motivo:
    - CK554: cliente / destinatario merci vuoto o senza un unico BP SAP;
    - CK555: materiale non presente in SAP_EXPORT_MARA;
    - CK556: area vendite non aperta per il materiale in SAP_EXPORT_MVKE;
    - CK557: prezzo non numerico o non maggiore di zero, scaglione non numerico o negativo.
  Con CK558 (stesso flag, default attivato) è tolta solo la riga dello scaglione con prezzo zero, la
  condizione resta. CK559 (stessa condizione con valori diversi tra Bologna e Faenza) è solo una segnalazione.
  Senza righe o senza modello l'Excel non è generato. Non è generato lo ZIP (rimossi quelli dei run
  precedenti).
  Output: /project/datalake/out_source_mdg/excel/ZPPC_<BO|FA>_MDGOUT_<YYYYMMDD_HHMI>.xlsx
depends:
  - ingestion.ingest_xlsx_to_ref
  - stg.ck554_zppc_cliente_in_sap
  - stg.ck555_zppc_materiale_in_sap
  - stg.ck556_zppc_area_vendite_materiale
  - stg.ck557_zppc_prezzo
  - stg.ck558_zppc_scaglione_zero
  - stg.ck559_zppc_prezzo_diverso
@bruin """

import os
import logging
import math
import sys
import psycopg2

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "stg"))
from prd_output_lib import remove_previous_zips, original_codes
from prd_discard_lib import add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled
from ck_query_lib import PPC_TABLES, PPC_KEY_COLS, COND_IS_SCALE, COND_RECORD, DISCOUNT_PARTNERS, data_col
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
CHECKS     = ["CK554", "CK555", "CK556", "CK557",
              "CK558"]   # CK558: object_key dello scaglione (chiave condizione | quantità), toglie solo lo scaglione
CONDITION_TYPE = "ZPPC"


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


def build_output(cur, table, source_name, cols, excluded, bp_map, keep_legacy) -> tuple[str | None, int]:
    qty = q(data_col(cur, table, "ConditionScaleQuantity"))
    order = ", ".join([q(COND_RECORD), f"COALESCE(TRIM({q(COND_IS_SCALE)}), '') = 'X'",
                       f"CASE WHEN TRIM({qty}) ~ '^[0-9]+(\\.[0-9]+)?$' THEN TRIM({qty})::numeric END"])
    cur.execute(f'SELECT {", ".join(q(c) for c in cols)} FROM raw.{q(table)} '
                f'WHERE "_source" = %s ORDER BY {order}', (source_name,))
    rows = cur.fetchall()
    key_idx = [cols.index(c) for c in PPC_KEY_COLS]
    scale_idx, qty_idx = cols.index(COND_IS_SCALE), cols.index(data_col(cur, table, "ConditionScaleQuantity"))
    partner_idx = [cols.index(c) for c in DISCOUNT_PARTNERS]
    row_key = lambda row: (table, "|".join((row[i] or "").strip() for i in key_idx))

    def hit_of(row):
        """Esclusione della condizione intera o, per una riga di scaglione, del solo scaglione."""
        hit = excluded.get(row_key(row))
        if not hit and (row[scale_idx] or "").strip() == "X":
            hit = excluded.get((table, row_key(row)[1] + "|" + (row[qty_idx] or "").strip()))
        return hit

    kept, dropped, n_trans = [], {}, 0
    for row in rows:
        hit = hit_of(row)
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
        add_discards(table, cols, discarded, check_id, lambda row: hit_of(row)[1])

    data = [tuple(sanitize(v) for v in row) for row in kept]
    # righe esportate nel modello di importazione SAP Modello_ZPPC.xlsx (out_source_mdg/excel)
    xlsx_path = write_condition_xlsx(CONDITION_TYPE, table, cols, data)
    log.info("  + raw.%s: %d righe esportate (%d codici trascodificati nel BP SAP%s), %d escluse dai controlli",
             table, len(kept), n_trans, ", opzione codice originale" if keep_legacy else "",
             len(rows) - len(kept))
    return xlsx_path, len(kept)


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    reset_discards(PPC_TABLES)
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            tables = [t for t in PPC_TABLES if table_exists(cur, "raw", t)]
            if not tables:
                log.info("Nessun file ZPPC in raw (%s) — nulla da esportare.", ", ".join(PPC_TABLES))
                return
            keep_legacy = original_codes()
            bp_map = {} if keep_legacy else get_bp_by_sort2(cur)
            excluded = get_excluded(cur)
            for table in tables:
                cols = get_columns(cur, table)
                cur.execute(f'SELECT DISTINCT "_source" FROM raw.{q(table)} WHERE "_source" IS NOT NULL ORDER BY 1')
                for (source_name,) in cur.fetchall():
                    log.info("=== Generazione Excel: %s ===", source_name)
                    xlsx_path, n_rows = build_output(cur, table, source_name, cols, excluded, bp_map, keep_legacy)
                    # per i listini solo l'Excel per SAP: tolti gli ZIP dei run precedenti
                    remove_previous_zips(OUTPUT_DIR, source_name)
                    if n_rows == 0:
                        log.warning("  ✗  %s: nessuna riga da esportare — Excel non generato", source_name)
                    elif xlsx_path:
                        log.info("  ✓  %s", xlsx_path)
            flush_discards()
    finally:
        conn.close()
    log.info("=== export_prezzi_cliente_zip completato ===")


if __name__ == "__main__":
    main()
