""" @bruin
name: prd.export_ordini_vendita_zip
type: python
description: >
  Genera l'archivio ZIP per SAP degli ordini di vendita aperti (flusso DM25_SD-OrdVen), con i CSV
  S_VBAK (testate), S_VBAP (posizioni), S_VBAP_COND (prezzi), S_VBEP (schedulazioni) e S_VBPA (partner).
  Partner: KUNNR(k/*) di S_VBPA è trascodificato nel BP SAP con SAP_EXPORT_BUT000, il vettore (SP) con
  BU_SORT1 e gli altri ruoli con BU_SORT2 (codici con più BP non trascodificati). Se il BP del committente (AG) è del
  gruppo ZDM, in AG, RG e RE va il cliente che in SAP_EXPORT_KNVP lo ha come destinatario merci (WE) nell'area vendite
  dell'ordine (ck_query_lib.so_zdm_rows_sql, controllo CK583); WE resta il BP ZDM. Con l'opzione
  "Codice BP originale" restano i codici del file, così come i codici senza BP se il controllo non esclude.
  Esclusioni, solo con il controllo attivo e il flag "Escludi dall'output" attivo nel catalogo
  (default: attivato), in discarded/<tabella>_discarded.xlsx con controllo e motivo:
    - ordine intero (tutte le tabelle): CK560 senza posizioni, CK561 partner (non vettore) senza BP,
      CK582 condizione di pagamento ZTERM non in SAP_EXPORT_T052, CK583 committente ZDM senza un cliente collegato;
    - posizione con prezzo e schedulazione: CK560 incompleta, CK563 materiale non in SAP, CK564 area
      vendite non aperta, CK565 stato 07/08 in MVKE, CK567 prezzo o quantità non maggiore di zero. Se sono escluse
      tutte le posizioni è escluso anche il resto dell'ordine;
    - solo la riga del vettore (SP): CK562 vettore senza BP.
  CK566 (data di consegna passata) è solo una segnalazione.
  Campi troncati nel file per SAP (TRUNCATE_COLS, senza spazi iniziali e finali): ZZIHREZ_E di S_VBAP a 12 caratteri.
  Data cardine nel file per SAP (S_VBAP, solo output): con ZZ1_MILESTONEDATEASSIG_SDI valorizzata lo stato
  ZZ1_MILESTONEDATESTATU_SDI è "A"; ZZ1_DATACONSEGNACLIENT_SDI è uguale alla data cardine. Se la data cardine è
  successiva alla data di riferimento dell'ambiente (so_ref_date di cfg.environments, pagina Ambienti SAP; vuota =
  regola non applicata) i sei campi ZZ1_INITIALREQUESTDATE_SDI ... ZZ1_DATACONSEGNACLIENT_SDI (MILESTONE_CLEAR) sono vuoti.
  Output: /project/datalake/out_source_mdg/<_source>_MDGOUT_<YYYYMMDD_HHMI>.zip
depends:
  - ingestion.ingest_xlsx_to_ref
  - stg.ck560_so_orphans
  - stg.ck561_so_cliente_in_sap
  - stg.ck562_so_vettore_in_sap
  - stg.ck563_so_materiale_in_sap
  - stg.ck564_so_area_vendite_materiale
  - stg.ck565_so_materiale_stato_sap
  - stg.ck566_so_consegna_passata
  - stg.ck567_so_prezzo_quantita
  - stg.ck582_so_zterm_t052
  - stg.ck583_so_committente_zdm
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
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "stg"))
from ck_query_lib import SO_ZDM_ROLES, so_zdm_rows_sql
from prd_output_lib import output_zip_path, original_codes
from prd_discard_lib import add_discards, flush_discards, reset_discards
from prd_merge_lib import exclusion_enabled

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG, OUT_MDG, env_setting  # noqa: E402

OUTPUT_DIR = OUT_MDG
AUDIT_COLS = {"_source", "_loaded_at", "_status", "_zip_source", "_xlsx_source"}
MASTER_TABLE, ITEM_TABLE, PARTNER_TABLE = "S_VBAK", "S_VBAP", "S_VBPA"
# Tabella -> {campo: lunghezza massima} nel file per SAP (il nome del campo è senza (k/*) e (*))
TRUNCATE_COLS = {"S_VBAP": {"ZZIHREZ_E": 12}}
# Data cardine delle posizioni (S_VBAP): stato, data di consegna al cliente e campi svuotati dopo la data
# di riferimento dell'ambiente (cfg.environments.so_ref_date)
MILESTONE_DATE, MILESTONE_STATUS, DELIVERY_DATE = ("ZZ1_MILESTONEDATEASSIG_SDI", "ZZ1_MILESTONEDATESTATU_SDI",
                                                   "ZZ1_DATACONSEGNACLIENT_SDI")
MILESTONE_SET_STATUS = "A"
MILESTONE_CLEAR = ["ZZ1_INITIALREQUESTDATE_SDI", "ZZ1_MILESTONEUSERASSI_SDI", "ZZ1_MILESTONEDATEENTRY_SDI",
                   MILESTONE_DATE, MILESTONE_STATUS, DELIVERY_DATE]
RAW_TABLES = [MASTER_TABLE, ITEM_TABLE, "S_VBAP_COND", "S_VBEP", PARTNER_TABLE]
# Controlli con esclusione dall'output, nell'ordine in cui è attribuito il motivo
CHECKS     = ["CK560", "CK561", "CK562", "CK563", "CK564", "CK565", "CK567", "CK582", "CK583"]
CARRIER    = "SP"   # ruolo partner del vettore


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


def field(cols, row, name) -> str:
    """Valore senza spazi del campo, qualunque sia il suffisso dell'intestazione (es. POSNR(k), POSNR(k/*))."""
    return (row[next(i for i, c in enumerate(cols) if c.split("(")[0] == name)] or "").strip()


def get_bp_map(cur, sort_col) -> dict:
    """Codice del vecchio ERP (BU_SORT1 o BU_SORT2) -> BP SAP; i codici con più BP restano fuori."""
    if not table_exists(cur, "ref", "SAP_EXPORT_BUT000"):
        log.warning("  ref.SAP_EXPORT_BUT000 non caricata — nessun partner trascodificabile")
        return {}
    cur.execute(f"""
        SELECT TRIM({q(sort_col)}), MIN(TRIM("PARTNER")), COUNT(DISTINCT TRIM("PARTNER"))
        FROM ref."SAP_EXPORT_BUT000" WHERE COALESCE(TRIM({q(sort_col)}), '') <> '' GROUP BY 1
    """)
    return {code: partner for code, partner, n in cur.fetchall() if n == 1}


def get_excluded(cur) -> tuple[dict, dict, dict]:
    """
    (ordini, posizioni, partner) da escludere -> (controllo, messaggio) del primo controllo che li segnala:
    ordini per VBELN, posizioni per (VBELN, POSNR), partner per (VBELN, PARVW, KUNNR).
    """
    orders, items, partners = {}, {}, {}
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
            parts, hit = [p.strip() for p in key.split("/")], (check_id, message)
            if check_id == "CK562":
                partners.setdefault(tuple(parts), hit)
            elif table in (MASTER_TABLE, PARTNER_TABLE):
                orders.setdefault(parts[0], hit)
            else:
                items.setdefault(tuple(parts[:2]), hit)
        log.info("  [%s] %d segnalazioni, escluse dall'output", check_id, len(rows))
    return orders, items, partners


def get_zdm_customers(cur) -> dict:
    """Ordine (VBELN) con committente del gruppo ZDM -> cliente SAP da scrivere in AG, RG e RE (solo se univoco)."""
    sql = so_zdm_rows_sql(cur)
    if not sql:
        return {}
    cur.execute(f"SELECT vbeln, cliente FROM ({sql}) x")
    rows = cur.fetchall()
    found = {vbeln: cliente for vbeln, cliente in rows if cliente}
    log.info("  Committenti ZDM: %d ordini, %d con il cliente collegato in SAP_EXPORT_KNVP", len(rows), len(found))
    return found


def milestone_rules(cols, ref_date):
    """
    Regole della data cardine per le righe di S_VBAP: restituisce una funzione che modifica la riga
    (lista) e risponde "svuotata", "impostata" o None; None se il file non ha i campi.
    ref_date: data di riferimento dell'ambiente (date) o None.
    """
    idx = {c.split("(")[0]: i for i, c in enumerate(cols)}
    if not all(c in idx for c in MILESTONE_CLEAR):
        return None
    ref = ref_date.strftime("%Y%m%d") if ref_date else None

    def apply(row):
        milestone = str(row[idx[MILESTONE_DATE]] or "").strip()
        if milestone:
            row[idx[MILESTONE_STATUS]] = MILESTONE_SET_STATUS
        row[idx[DELIVERY_DATE]] = milestone
        if ref and len(milestone) == 8 and milestone.isdigit() and milestone > ref:
            for c in MILESTONE_CLEAR:
                row[idx[c]] = ""
            return "svuotata"
        return "impostata" if milestone else None
    return apply


def sanitize(val):
    if val is None: return ""
    if isinstance(val, float) and math.isnan(val): return ""
    if isinstance(val, str) and val.strip() == "NaN": return ""
    return val


def build_zip(cur, source_name, cols_map, excluded, carrier_map, customer_map, zdm_map,
              ref_date=None) -> tuple[bytes, int]:
    """(contenuto dello ZIP, numero di ordini esportati)."""
    orders, items, partners = dict(excluded[0]), excluded[1], excluded[2]
    data = {}
    for table, cols in cols_map.items():
        cur.execute(f'SELECT {", ".join(q(c) for c in cols)} FROM raw.{q(table)} WHERE "_source" = %s '
                    'ORDER BY "_loaded_at", ctid', (source_name,))
        data[table] = cur.fetchall()

    # Ordini rimasti senza posizioni: esclusi con il motivo della prima posizione esclusa
    if ITEM_TABLE in data:
        kept, first_hit = set(), {}
        for row in data[ITEM_TABLE]:
            order, pos = field(cols_map[ITEM_TABLE], row, "VBELN"), field(cols_map[ITEM_TABLE], row, "POSNR")
            hit = items.get((order, pos))
            if hit:
                first_hit.setdefault(order, hit)
            else:
                kept.add(order)
        for order, (check_id, message) in first_hit.items():
            if order not in kept:
                orders.setdefault(order, (check_id, f"Tutte le posizioni dell'ordine sono escluse: {message}"))

    buf, n_orders = io.BytesIO(), 0
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for table, cols in cols_map.items():
            has_pos = any(c.split("(")[0] == "POSNR" for c in cols)

            def hit_of(row):
                order = field(cols, row, "VBELN")
                hit = items.get((order, field(cols, row, "POSNR"))) if has_pos else None   # motivo della posizione
                if not hit:
                    hit = orders.get(order)
                if not hit and table == PARTNER_TABLE:
                    hit = partners.get((order, field(cols, row, "PARVW"), field(cols, row, "KUNNR")))
                return hit

            cut = {i: TRUNCATE_COLS[table][c.split("(")[0]] for i, c in enumerate(cols)
                   if c.split("(")[0] in TRUNCATE_COLS.get(table, {})}
            out, dropped, n_trans, n_cut, n_zdm = [], {}, 0, 0, 0
            milestone = milestone_rules(cols, ref_date) if table == ITEM_TABLE else None
            n_milestone = {"impostata": 0, "svuotata": 0}
            for row in data[table]:
                hit = hit_of(row)
                if hit:
                    dropped.setdefault(hit[0], []).append(row)
                    continue
                row = [sanitize(v) for v in row]
                for i, size in cut.items():
                    if isinstance(row[i], str):
                        value = row[i].strip()
                        n_cut += len(value) > size
                        row[i] = value[:size]
                if milestone:
                    outcome = milestone(row)
                    if outcome:
                        n_milestone[outcome] += 1
                if table == PARTNER_TABLE:
                    role = field(cols, row, "PARVW")
                    bp_map = carrier_map if role == CARRIER else customer_map
                    bp = bp_map.get(field(cols, row, "KUNNR"))
                    if role in SO_ZDM_ROLES and field(cols, row, "VBELN") in zdm_map:
                        bp = zdm_map[field(cols, row, "VBELN")]   # cliente del destinatario merci ZDM
                        n_zdm += 1
                    if bp:
                        row[next(i for i, c in enumerate(cols) if c.split("(")[0] == "KUNNR")] = bp
                        n_trans += 1
                out.append(row)
            for check_id, rows in dropped.items():
                add_discards(table, cols, rows, check_id, lambda row: hit_of(row)[1])
            if table == MASTER_TABLE:
                n_orders = len(out)
            if out:
                text = io.StringIO()
                writer = csv.writer(text, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
                writer.writerow(cols)
                writer.writerows(out)
                zf.writestr(f"{table}.csv", text.getvalue().encode("utf-8"))
            log.info("  + raw.%s: %d righe esportate, %d escluse dai controlli%s%s", table, len(out),
                     len(data[table]) - len(out),
                     f", {n_trans} partner trascodificati nel BP SAP ({n_zdm} con il cliente del committente ZDM)"
                     if table == PARTNER_TABLE else "",
                     f", {n_cut} valori troncati ({', '.join(cols[i] for i in cut)})" if n_cut else "")
            if milestone:
                log.info("  [DATA CARDINE] S_VBAP: stato '%s' e data di consegna al cliente dalla data cardine su %d "
                         "posizioni; %d posizioni con data cardine successiva al %s, campi della data cardine vuoti",
                         MILESTONE_SET_STATUS, n_milestone["impostata"], n_milestone["svuotata"],
                         ref_date.strftime("%d/%m/%Y") if ref_date else "(data di riferimento non impostata)")
            elif table == ITEM_TABLE:
                log.warning("  [DATA CARDINE] S_VBAP senza i campi %s — regole non applicate", ", ".join(MILESTONE_CLEAR))
    return buf.getvalue(), n_orders


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    reset_discards(RAW_TABLES)
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            if not table_exists(cur, "raw", MASTER_TABLE):
                log.info("raw.%s non trovata — nessun ordine di vendita da esportare.", MASTER_TABLE)
                return
            cols_map = {}
            for table in RAW_TABLES:
                if table_exists(cur, "raw", table):
                    cols_map[table] = get_columns(cur, table)
                else:
                    log.warning("  raw.%s — tabella non trovata, verrà omessa.", table)
            keep_legacy = original_codes()
            carrier_map  = {} if keep_legacy else get_bp_map(cur, "BU_SORT1")
            customer_map = {} if keep_legacy else get_bp_map(cur, "BU_SORT2")
            zdm_map      = {} if keep_legacy else get_zdm_customers(cur)
            excluded = get_excluded(cur)
            ref_date = env_setting("so_ref_date")
            log.info("  Data di riferimento degli ordini di vendita (Ambienti SAP): %s",
                     ref_date.strftime("%d/%m/%Y") if ref_date else "non impostata")
            cur.execute(f'SELECT DISTINCT "_source" FROM raw.{q(MASTER_TABLE)} WHERE "_source" IS NOT NULL ORDER BY 1')
            for (source_name,) in cur.fetchall():
                log.info("=== Generazione ZIP: %s ===", source_name)
                zip_bytes, n_orders = build_zip(cur, source_name, cols_map, excluded, carrier_map, customer_map,
                                               zdm_map, ref_date)
                output_path = output_zip_path(OUTPUT_DIR, source_name)   # rimuove anche il precedente
                if n_orders == 0:
                    log.warning("  ✗  %s: nessun ordine da esportare — ZIP non generato", source_name)
                    continue
                with open(output_path, "wb") as f:
                    f.write(zip_bytes)
                log.info("  ✓  %s  (%d ordini, %.1f KB)", output_path, n_orders, len(zip_bytes) / 1024)
            flush_discards()
    finally:
        conn.close()
    log.info("=== export_ordini_vendita_zip completato ===")


if __name__ == "__main__":
    main()
