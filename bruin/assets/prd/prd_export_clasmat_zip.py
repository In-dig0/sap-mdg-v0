""" @bruin
name: prd.export_clasmat_zip
type: python
description: >
  Genera l'archivio ZIP di output per la classificazione dei materiali (flusso DM02A_MM-Clasmat):
    - S_CLF_MAT_KSSK_HEAD  (assegnazione materiale - classe)
    - S_CLF_MAT_AUSP_CHAR  (valori delle caratteristiche di tipo carattere)
    - S_CLF_MAT_AUSP_NUM   (valori delle caratteristiche numeriche)
  Esclusioni (solo con check attivo e flag "Escludi dall'output" attivo nel catalogo):
    - CK226 (default attivata): righe con chiave duplicata nel file, esclusa la chiave dal file in
      cui è duplicata;
    - CK539 (default attivata): materiali non presenti in SAP_EXPORT_MARC, esclusi da tutti e tre
      i file.
  Le righe escluse finiscono in discarded/<tabella>_discarded.xlsx con controllo e motivo.
  Cliente della caratteristica TG_CODCLIENTE (S_CLF_MAT_AUSP_CHAR, solo nell'output):
    - la riga è replicata per ogni cliente di ref.SAP_TRASCO_TARG con gli stessi TG_LAYOUT e
      TG_LOGO del materiale (prima il cliente del file, poi gli altri in ordine di codice);
    - il cliente è trascodificato nel BP SAP con SAP_EXPORT_BUT000 (BU_SORT2 = codice cliente);
      con l'opzione "Codice BP originale" resta il codice del file;
    - POSNR(k/*) progressivo (001, 002, ...) sulle righe scritte per il materiale;
    - cliente vuoto o non trascodificato: riga non scritta (quella del file va negli scarti con
      CK540, che la segnala anche negli esiti dei controlli).
  Le righe aggiunte sono elencate in report/<ZIP>_righe_aggiunte.xlsx (letto dalla quadratura).
  Il CSV usa separatore ";" e non include colonne audit.
  Un ZIP separato per ogni valore distinto di _source.
  Output: /project/datalake/out_source_mdg/<_source>_MDGOUT_<YYYYMMDD_HHMI>.zip
depends:
  - ingestion.ingest_xlsx_to_ref
  - stg.ck226_clasmat_chiave_duplicata
  - stg.ck539_clasmat_materiale_in_sap_marc
  - stg.ck540_clasmat_cliente_in_sap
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
from prd_discard_lib import REPORT_DIR, write_xlsx, add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled
from ck_query_lib import CLASMAT_KEYS, CLASMAT_MATERIAL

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
RAW_TABLES   = list(CLASMAT_KEYS)          # ordine nello ZIP: testata, valori carattere, valori numerici
MASTER_TABLE = "S_CLF_MAT_KSSK_HEAD"
DUP_CHECK, DUP_REASON = "CK226", "Chiave duplicata nel file (colonne chiave (k)): lasciare una sola riga"
MAT_CHECK, MAT_REASON = "CK539", "Materiale non presente in SAP (SAP_EXPORT_MARC)"
CHAR_TABLE   = "S_CLF_MAT_AUSP_CHAR"
CUST_CHAR    = "TG_CODCLIENTE"             # caratteristica con il codice cliente
TARG_TABLE   = "SAP_TRASCO_TARG"           # clienti per TG_LAYOUT / TG_LOGO
TARG_CUST, TARG_LAYOUT, TARG_LOGO = "Cod Cli", "TG_LAYOUT", "TG_LOGO"
CUST_CHECK, CUST_REASON = "CK540", "Cliente di TG_CODCLIENTE vuoto o senza BP SAP (BU_SORT2 in SAP_EXPORT_BUT000)"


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


def failing(cur, check_id):
    """(tabella, object_key) con esito non Ok nell'ultimo run del check."""
    cur.execute("""
        SELECT DISTINCT source_table, object_key FROM stg.check_results
        WHERE check_id = %s AND status <> 'Ok'
          AND run_id = (SELECT MAX(run_id) FROM stg.check_results WHERE check_id = %s)
    """, (check_id, check_id))
    return cur.fetchall()


def get_exclusions(cur):
    """
    dup_keys: {tabella: object_key duplicati} (CK226); bad_materials: materiali da escludere da
    tutti i file (CK539, PRODUCT = terzo campo dell'object_key). Vuoti se l'esclusione non è attiva.
    """
    dup_keys, bad_materials = {}, set()
    if exclusion_enabled(cur, DUP_CHECK):
        for table, key in failing(cur, DUP_CHECK):
            dup_keys.setdefault(table, set()).add(key)
        if dup_keys:
            log.warning("  *** [%s] %d chiavi duplicate ESCLUSE dal loro file",
                        DUP_CHECK, sum(len(v) for v in dup_keys.values()))
    if exclusion_enabled(cur, MAT_CHECK):
        mat_pos = CLASMAT_KEYS[MASTER_TABLE].index(CLASMAT_MATERIAL)
        bad_materials = {key.split("|")[mat_pos] for _, key in failing(cur, MAT_CHECK) if key.count("|") >= mat_pos}
        if bad_materials:
            log.warning("  *** [%s] %d materiali non in SAP ESCLUSI da tutti i file", MAT_CHECK, len(bad_materials))
    return dup_keys, bad_materials


def sanitize(val):
    if val is None: return ""
    if isinstance(val, float) and math.isnan(val): return ""
    if isinstance(val, str) and val.strip() == "NaN": return ""
    return val


def apply_exclusions(table, cols, rows, dup_keys, bad_materials, source_name):
    """Toglie le righe di CK539 (materiale) e di CK226 (chiave duplicata) e le scrive negli scarti."""
    key_idx = [cols.index(c) for c in CLASMAT_KEYS[table]]
    mat_idx = cols.index(CLASMAT_MATERIAL)
    key_of = lambda r: "|".join((r[i] or "").strip() for i in key_idx)
    if bad_materials:
        out = [r for r in rows if (r[mat_idx] or "").strip() in bad_materials]
        if out:
            add_discards(table, cols, out, MAT_CHECK, MAT_REASON)
            log.warning("  *** [%s] %s: %d righe escluse ('%s')", MAT_CHECK, table, len(out), source_name)
            rows = [r for r in rows if (r[mat_idx] or "").strip() not in bad_materials]
    dups = dup_keys.get(table)
    if dups:
        out = [r for r in rows if key_of(r) in dups]
        if out:
            add_discards(table, cols, out, DUP_CHECK, DUP_REASON)
            log.warning("  *** [%s] %s: %d righe escluse ('%s')", DUP_CHECK, table, len(out), source_name)
            rows = [r for r in rows if key_of(r) not in dups]
    return rows


def ref_exists(cur, table):
    cur.execute("SELECT to_regclass(%s)", (f"ref.{q(table)}",))
    return cur.fetchone()[0] is not None


def get_targ_customers(cur) -> dict:
    """(TG_LAYOUT, TG_LOGO) -> clienti di ref.SAP_TRASCO_TARG in ordine di codice."""
    if not ref_exists(cur, TARG_TABLE):
        log.warning("  ref.%s non caricata — TG_CODCLIENTE non replicato", TARG_TABLE)
        return {}
    cur.execute(f"""
        SELECT DISTINCT TRIM({q(TARG_LAYOUT)}), TRIM({q(TARG_LOGO)}), TRIM({q(TARG_CUST)})
        FROM ref.{q(TARG_TABLE)} WHERE COALESCE(TRIM({q(TARG_CUST)}), '') <> '' ORDER BY 1, 2, 3
    """)
    targ = {}
    for layout, logo, cust in cur.fetchall():
        targ.setdefault((layout, logo), []).append(cust)
    return targ


def get_bp_by_sort2(cur) -> dict:
    """Codice cliente (BU_SORT2) -> BP SAP; i codici con più BP sono ambigui e restano fuori."""
    if not ref_exists(cur, "SAP_EXPORT_BUT000"):
        log.warning("  ref.SAP_EXPORT_BUT000 non caricata — TG_CODCLIENTE non trascodificato")
        return {}
    cur.execute("""
        SELECT TRIM("BU_SORT2"), MIN(TRIM("PARTNER")), COUNT(DISTINCT TRIM("PARTNER"))
        FROM ref."SAP_EXPORT_BUT000" WHERE COALESCE(TRIM("BU_SORT2"), '') <> '' GROUP BY 1
    """)
    bp_map = {}
    for sort2, partner, n in cur.fetchall():
        if n == 1:
            bp_map[sort2] = partner
        else:
            log.warning("  [TRASCODIFICA] BU_SORT2 %s su %d BP SAP — ambiguo, non trascodificato", sort2, n)
    return bp_map


def expand_customers(cols, rows, targ, bp_map, keep_legacy, source_name, added):
    """
    S_CLF_MAT_AUSP_CHAR: replica la riga TG_CODCLIENTE per i clienti di SAP_TRASCO_TARG con gli
    stessi TG_LAYOUT / TG_LOGO del materiale, con il BP SAP (BU_SORT2) e POSNR progressivo.
    added riceve il dettaglio delle righe aggiunte rispetto al file.
    """
    ci, mi = cols.index("CHARACT(k/*)"), cols.index(CLASMAT_MATERIAL)
    vi, pi = cols.index("VALUE_CHAR"), cols.index("POSNR(k/*)")
    val = lambda r, i: (r[i] or "").strip()
    attrs = {}                                 # materiale -> {caratteristica: valore}
    for r in rows:
        if val(r, ci) in (TARG_LAYOUT, TARG_LOGO):
            attrs.setdefault(val(r, mi), {})[val(r, ci)] = val(r, vi)
    out, dropped, n_mat = [], [], 0
    for r in rows:
        if val(r, ci) != CUST_CHAR:
            out.append(r)
            continue
        n_mat += 1
        material, cust0 = val(r, mi), val(r, vi)
        a = attrs.get(material, {})
        others = [c for c in targ.get((a.get(TARG_LAYOUT), a.get(TARG_LOGO)), []) if c != cust0]
        width = max(len(val(r, pi)), 3)
        posnr = 0
        for cust in [cust0] + others:
            code = cust if keep_legacy else bp_map.get(cust)
            if not code:
                if cust == cust0:
                    dropped.append(r)
                continue
            posnr += 1
            new = list(r)
            new[vi], new[pi] = code, str(posnr).zfill(width)
            out.append(tuple(new))
            if cust != cust0:
                added.append([CHAR_TABLE, material, cust0, cust, code, new[pi]])
    if dropped:
        add_discards(CHAR_TABLE, cols, dropped, CUST_CHECK, CUST_REASON)
        log.warning("  [TRASCODIFICA] %s: %d righe %s non scritte, cliente senza BP SAP ('%s')",
                    CHAR_TABLE, len(dropped), CUST_CHAR, source_name)
    log.info("  [%s] %d materiali, %d righe aggiunte per i clienti di %s ('%s')",
             CUST_CHAR, n_mat, len(added), TARG_TABLE, source_name)
    return out


def added_path(source_name):
    return os.path.join(REPORT_DIR, f"{os.path.splitext(source_name)[0]}_righe_aggiunte.xlsx")


def write_added(source_name, added):
    """report/<ZIP>_righe_aggiunte.xlsx: riepilogo (TABELLA, RIGHE) per la quadratura e dettaglio."""
    path = added_path(source_name)
    if not added:
        if os.path.exists(path):
            os.remove(path)
        return
    write_xlsx(path, [
        ("riepilogo", ["TABELLA", "RIGHE"], [[CHAR_TABLE, len(added)]]),
        ("dettaglio", ["TABELLA", "MATERIALE", "CLIENTE_FILE", "CLIENTE_TARG", "TG_CODCLIENTE", "POSNR"], added),
    ])
    log.info("  %d righe aggiunte: %s", len(added), path)


def build_zip(cur, source_name, cols_map, dup_keys, bad_materials, targ=None, bp_map=None,
              keep_legacy=False, added=None) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for table, cols in cols_map.items():
            cur.execute(f'SELECT {", ".join(q(c) for c in cols)} FROM raw.{q(table)} '
                        'WHERE "_source" = %s ORDER BY 1', (source_name,))
            rows = apply_exclusions(table, cols, cur.fetchall(), dup_keys, bad_materials, source_name)
            if table == CHAR_TABLE and added is not None:
                rows = expand_customers(cols, rows, targ or {}, bp_map or {}, keep_legacy, source_name, added)
            if not rows:
                log.info("  raw.%s: 0 righe per '%s' — skip", table, source_name)
                continue
            out = io.StringIO()
            writer = csv.writer(out, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
            writer.writerow(cols)
            writer.writerows([tuple(sanitize(v) for v in row) for row in rows])
            zf.writestr(f"{table}.csv", out.getvalue().encode("utf-8"))
            log.info("  + raw.%s: %d righe", table, len(rows))
    return buf.getvalue()


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    reset_discards(RAW_TABLES)
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            if not table_exists(cur, MASTER_TABLE):
                log.warning("raw.%s non trovata — export annullato.", MASTER_TABLE)
                return
            cols_map = {}
            for table in RAW_TABLES:
                if table_exists(cur, table):
                    cols_map[table] = get_columns(cur, table)
                else:
                    log.warning("  raw.%s — tabella non trovata, verrà omessa.", table)
            cur.execute(f'SELECT DISTINCT "_source" FROM raw.{q(MASTER_TABLE)} WHERE "_source" IS NOT NULL ORDER BY 1')
            sources = [r[0] for r in cur.fetchall()]
            if not sources:
                log.info("Nessuna classificazione in raw.%s — nulla da esportare.", MASTER_TABLE)
                return
            dup_keys, bad_materials = get_exclusions(cur)
            keep_legacy = original_codes()
            targ, bp_map = get_targ_customers(cur), ({} if keep_legacy else get_bp_by_sort2(cur))
            for source_name in sources:
                log.info("=== Generazione ZIP: %s ===", source_name)
                added = []
                zip_bytes = build_zip(cur, source_name, cols_map, dup_keys, bad_materials,
                                      targ, bp_map, keep_legacy, added)
                write_added(source_name, added)
                output_path = output_zip_path(OUTPUT_DIR, source_name)
                with open(output_path, "wb") as f:
                    f.write(zip_bytes)
                log.info("  ✓  %s  (%.1f KB)", output_path, len(zip_bytes) / 1024)
            flush_discards()
    finally:
        conn.close()
    log.info("=== export_clasmat_zip completato ===")


if __name__ == "__main__":
    main()
