""" @bruin
name: prd.reconcile_zip
type: python
description: >
  Quadratura finale: confronta il numero di record nelle tabelle raw
  con il numero di righe scritte nei corrispondenti CSV dentro i file ZIP
  nella cartella out_source_mdg.
  Produce un report di quadratura nel log della pipeline con evidenza
  di eventuali discrepanze. Le righe escluse di proposito sono sottratte dal
  conteggio raw e indicate nella colonna "esclusi":
    - righe filtrate nel merge verso prd (VIES, coordinate bancarie IT/UE o
      incomplete, record STG cancellati);
    - righe scritte dagli export nei file discarded/<tabella>_discarded.xlsx (orfani,
      partner senza riferimento, check con esclusione dall'output);
    - righe di BP già presenti in SAP, dai riepiloghi report/<nome ZIP>_gia_in_SAP.xlsx.
  Le descrizioni dei materiali aggiunte da stg.S_MAKT_STG (report/<nome ZIP>_descrizioni_S_MAKT_STG.xlsx)
  sono sommate al conteggio raw di S_MAKT.
  Scrive il report di quadratura in out_source_mdg/report/reconcile_report.xlsx e il riepilogo
  degli scarti del run in out_source_mdg/discarded/RIEPILOGO_SCARTI.xlsx (righe per file di
  scarto, controllo e motivo, compresi gli scarti dell'ingestione).
  Lo ZIP integrativo DM02A_MM-Clasmat_IBP resta fuori dalla quadratura: viene da un file Excel,
  non dalle tabelle raw.
  Rimuove i file delle versioni precedenti: scarti e riepiloghi nella cartella principale (ora
  in discarded/ e report/) e i CSV di discarded/ e report/ (ora in Excel).
depends:
  - prd.export_suppliers_zip
  - prd.export_clienti_zip
  - prd.export_clienti_add_zip
  - prd.export_dest_merci_zip
  - prd.export_materiali_zip
  - prd.export_bom_zip
  - prd.export_inforecord_zip
  - prd.export_maritc_zip
  - prd.export_cicli_lavoro_zip
  - prd.export_custmat_zip
  - prd.export_ordini_acquisto_zip
  - prd.export_ordini_vendita_zip
  - prd.export_stock_fisico_zip
  - prd.export_stock_logico_zip
  - prd.export_contratti_zip
  - prd.export_clasmat_zip
  - prd.export_clasmat_ibp_zip
  - prd.export_listini_zip
  - prd.export_sconti_zip
  - prd.export_sconti_zspg_zspp_zip
  - prd.export_prezzi_cliente_zip
  - prd.export_clienti_vendite_xlsx
  - prd.export_fornitori_conto_lavoro_xlsx
  - prd.export_origine_inforecord_xlsx
@bruin """

import os
import io
import csv
import zipfile
import logging
import sys
from collections import Counter
import psycopg2

sys.path.insert(0, os.path.dirname(__file__))
from prd_export_clienti_zip import PRD_CSV_NAME as PRD_CSV_NAME_CLIENTI
from prd_export_dest_merci_zip import PRD_CSV_NAME as PRD_CSV_NAME_DM
from prd_export_suppliers_zip import CSV_NAME as CSV_NAME_FORNITORI
from prd_export_contratti_zip import ZIP_PREFIX as CONTRATTI_ZIP, TABLE_SUFFIX as CONTRATTI_SUFFIX
from prd_export_stock_logico_zip import ZIP_PREFIX as LOGICO_ZIP, TABLE_SUFFIX as LOGICO_SUFFIX
from prd_export_clasmat_ibp_zip import ZIP_STEM as CLASMAT_IBP_ZIP
from prd_output_lib import zip_stem
from prd_export_sconti_zspg_zspp_zip import output_name
from ck_query_lib import COND_TABLES, COND_TYPES, ORIGIN_TABLE, PRICE_TABLES, DISCOUNT_TABLES, PPC_TABLES
from prd_sap_template_lib import count_condition_rows
from prd_output_lib import EXCEL_DIR
from prd_export_origine_inforecord_xlsx import OUTPUT_STEM as ORIGIN_XLSX, count_rows as count_origin_rows
from prd_export_materiali_zip import ADDED_SUFFIX as DESCR_ADDED_SUFFIX, DESCR_TABLE, count_added as count_descr_added
from prd_discard_lib import DISCARDED_DIR, REPORT_DIR, count_discarded, read_xlsx, write_xlsx

# Tabelle prd con nome diverso dalla tabella raw corrispondente
PRD_TO_RAW = {**PRD_CSV_NAME_CLIENTI, **PRD_CSV_NAME_DM}

# CSV negli ZIP (e nei riepiloghi dei BP già in SAP) con nome diverso dalla tabella raw
CSV_TO_RAW = {csv: table for table, csv in CSV_NAME_FORNITORI.items()}
# Sconti ZSPG / ZSPP: un CSV per tipo condizione (ZSPG_BO, ZSPP_BO) dalla stessa tabella (ZSPG_ZSPP_BO)
CSV_TO_RAW.update({output_name(table, ctype): table for table in COND_TABLES for ctype in COND_TYPES})
# Condizioni di prezzo e sconti: solo l'Excel per SAP in excel/ (nessuno ZIP), nome del file -> tabella raw
CONDITION_XLSX = {**{t: t for t in PRICE_TABLES + DISCOUNT_TABLES + PPC_TABLES},
                  **{output_name(t, c): t for t in COND_TABLES for c in COND_TYPES}}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG, OUT_MDG  # noqa: E402

OUTPUT_DIR  = OUT_MDG
REPORT_FILE   = os.path.join(REPORT_DIR, "reconcile_report.xlsx")
SUMMARY_FILE  = os.path.join(DISCARDED_DIR, "RIEPILOGO_SCARTI.xlsx")
INGESTION_DISCARDS = "ingestione_scarti.xlsx"


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def get_raw_counts(conn) -> dict[str, int]:
    """
    Restituisce il conteggio righe esatto (COUNT(*)) di tutte le tabelle dello
    schema raw. La stima di pg_stat_user_tables (n_live_tup) subito dopo il
    caricamento può essere non aggiornata e produrre differenze inesistenti.
    """
    counts = {}
    with conn.cursor() as cur:
        cur.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'raw' ORDER BY 1")
        for (table,) in cur.fetchall():
            cur.execute(f'SELECT COUNT(*) FROM raw."{table.replace(chr(34), chr(34) * 2)}"')
            counts[table] = cur.fetchone()[0]
    return counts


def get_prd_exclusions(conn, raw_counts: dict[str, int]) -> dict[str, int]:
    """
    Righe raw filtrate nel merge verso prd (le tabelle prd sostituiscono le raw
    nell'export): raw - prd per ogni tabella prd con la corrispondente tabella raw.
    Un valore negativo indica righe aggiunte nel merge (es. operazioni e cicli da STG).
    """
    excluded = {}
    with conn.cursor() as cur:
        cur.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'prd' ORDER BY 1")
        for (prd_table,) in cur.fetchall():
            raw_table = PRD_TO_RAW.get(prd_table, prd_table)
            if raw_table not in raw_counts:
                continue
            cur.execute(f'SELECT COUNT(*) FROM prd."{prd_table.replace(chr(34), chr(34) * 2)}"')
            n = raw_counts[raw_table] - cur.fetchone()[0]
            if n:
                excluded[raw_table] = n
    return excluded


def get_discard_exclusions(raw_tables) -> dict[str, int]:
    """Righe scritte dagli export in discarded/<tabella>_discarded.xlsx (foglio "discarded")."""
    excluded = {}
    for table in raw_tables:
        n = count_discarded(table)
        if n > 0:
            excluded[table] = n
    return excluded


def get_already_in_sap_exclusions() -> dict[str, int]:
    """Righe degli oggetti già in SAP (BP, info record cliente-materiale, materiali) escluse dagli export (somma della colonna RIGHE per TABELLA)."""
    excluded = {}
    if not os.path.isdir(REPORT_DIR):
        return excluded
    for name in os.listdir(REPORT_DIR):
        if not name.endswith("_gia_in_SAP.xlsx"):
            continue
        header, rows = read_xlsx(os.path.join(REPORT_DIR, name))
        for row in rows:
            row = dict(zip(header, row))
            table = CSV_TO_RAW.get(row["TABELLA"], row["TABELLA"])
            excluded[table] = excluded.get(table, 0) + int(row["RIGHE"])
    return excluded


def get_added_descriptions() -> int:
    """Descrizioni dei materiali aggiunte da stg.S_MAKT_STG in S_MAKT.csv (report/<nome ZIP>_descrizioni_S_MAKT_STG.xlsx)."""
    if not os.path.isdir(REPORT_DIR):
        return 0
    return sum(count_descr_added(os.path.join(REPORT_DIR, n)) for n in os.listdir(REPORT_DIR)
               if n.endswith(DESCR_ADDED_SUFFIX))


def count_csv_rows(zip_path: str) -> dict[str, int]:
    """
    Conta le righe dati (esclusa l'intestazione) in ogni CSV dentro uno ZIP.
    Ritorna dict {nome_tabella: nr_righe}.
    """
    result = {}
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            for name in zf.namelist():
                if not name.endswith(".csv"):
                    continue
                table = name.replace(".csv", "")
                table = CSV_TO_RAW.get(table, table)
                with zf.open(name) as f:
                    # Conta le righe lette (escludi header)
                    reader = csv.reader(
                        io.TextIOWrapper(f, encoding="utf-8"),
                        delimiter=";"
                    )
                    n = -1  # -1 per escludere l'header
                    for _ in reader:
                        n += 1
                result[table] = max(n, 0)
    except Exception as e:
        log.warning("  Errore lettura ZIP %s: %s", zip_path, e)
    return result


def remove_legacy_files():
    """
    File di scarto e riepiloghi scritti nella cartella principale dalle versioni precedenti
    (ora in discarded/ e report/): rimossi, così in out_source_mdg restano gli output per SAP.
    """
    for name in os.listdir(OUTPUT_DIR):
        path = os.path.join(OUTPUT_DIR, name)
        if os.path.isfile(path) and (name.endswith(("_discarded.csv", "_gia_in_SAP.csv"))
                                     or name == "reconcile_report.csv"):
            os.remove(path)
            log.info("  Rimosso file della versione precedente: %s", path)
    for folder in (DISCARDED_DIR, REPORT_DIR):
        if not os.path.isdir(folder):
            continue
        for name in os.listdir(folder):
            if name.lower().endswith(".csv"):
                os.remove(os.path.join(folder, name))
                log.info("  Rimosso file CSV della versione precedente: %s", os.path.join(folder, name))


def write_discard_summary():
    """
    RIEPILOGO_SCARTI.xlsx: righe scartate del run per file di scarto, controllo e motivo
    (file <tabella>_discarded.xlsx degli export e ingestione_scarti.xlsx dell'ingestione).
    """
    if os.path.exists(SUMMARY_FILE):
        os.remove(SUMMARY_FILE)
    if not os.path.isdir(DISCARDED_DIR):
        return
    counts = Counter()
    for name in sorted(os.listdir(DISCARDED_DIR)):
        path = os.path.join(DISCARDED_DIR, name)
        if name == INGESTION_DISCARDS:
            header, rows = read_xlsx(path)
            i_t, i_m = header.index("TABELLA"), header.index("MOTIVO")
            for row in rows:
                counts[(name, row[i_t], "INGESTIONE", row[i_m])] += 1
        elif name.endswith("_discarded.xlsx") and not name.startswith("CK"):
            header, rows = read_xlsx(path, "discarded")
            for row in rows:
                counts[(name, name[:-len("_discarded.xlsx")], row[0], row[1])] += 1
    if not counts:
        log.info("  Nessuno scarto nel run — riepilogo non generato")
        return
    write_xlsx(SUMMARY_FILE, [("riepilogo", ["FILE", "TABELLA", "CONTROLLO", "MOTIVO", "RIGHE"],
                               [[*k, n] for k, n in sorted(counts.items())])])
    log.info("  Riepilogo scarti: %d righe in %d gruppi — %s", sum(counts.values()), len(counts), SUMMARY_FILE)


def main():
    remove_legacy_files()
    write_discard_summary()
    conn = get_connection()
    try:
        log.info("=== Quadratura record raw <-> ZIP ===")

        # ── 1. Conteggio tabelle raw ─────────────────────────────────────────
        raw_counts = get_raw_counts(conn)
        log.info("  Tabelle raw trovate: %d", len(raw_counts))
        excluded_counts = get_prd_exclusions(conn, raw_counts)
        for table, n in excluded_counts.items():
            if n > 0:
                log.info("  Esclusi di proposito: %s — %d righe filtrate nel merge verso prd", table, n)
            else:
                log.info("  Aggiunti nel merge: %s — %d righe in più in prd (da STG)", table, -n)
        for table, n in get_discard_exclusions(raw_counts).items():
            excluded_counts[table] = excluded_counts.get(table, 0) + n
            log.info("  Esclusi di proposito: %s — %d righe nel file di scarto", table, n)
        for table, n in get_already_in_sap_exclusions().items():
            excluded_counts[table] = excluded_counts.get(table, 0) + n
            log.info("  Esclusi di proposito: %s — %d righe di oggetti già in SAP", table, n)
        n = get_added_descriptions()
        if n:
            excluded_counts[DESCR_TABLE] = excluded_counts.get(DESCR_TABLE, 0) - n
            log.info("  Aggiunti: %s — %d descrizioni da stg.S_MAKT_STG", DESCR_TABLE, n)

        # ── 2. Conteggio CSV nei ZIP ─────────────────────────────────────────
        zip_counts: dict[str, int] = {}   # {table: nr_righe_nel_zip}
        zip_source: dict[str, str] = {}   # {table: nome_zip}

        zip_files = sorted([
            f for f in os.listdir(OUTPUT_DIR)
            if f.endswith(".zip") and zip_stem(f) != CLASMAT_IBP_ZIP   # non deriva da raw
        ])

        xlsx_files = sorted(f for f in (os.listdir(EXCEL_DIR) if os.path.isdir(EXCEL_DIR) else [])
                            if f.endswith(".xlsx") and zip_stem(f) in {**CONDITION_XLSX, ORIGIN_XLSX: ORIGIN_TABLE})

        if not zip_files and not xlsx_files:
            log.warning("  Nessun file ZIP trovato in %s — quadratura impossibile.", OUTPUT_DIR)
            return

        log.info("  File ZIP trovati: %s", zip_files)

        for zf_name in zip_files:
            zf_path = os.path.join(OUTPUT_DIR, zf_name)
            csv_rows = count_csv_rows(zf_path)
            if zf_name.startswith(CONTRATTI_ZIP):   # CSV dei contratti -> raw."<nome>#CONTRATTI"
                csv_rows = {t + CONTRATTI_SUFFIX: n for t, n in csv_rows.items()}
            elif zf_name.startswith(LOGICO_ZIP):   # CSV delle giacenze logiche -> raw."<nome>#LOGICO"
                csv_rows = {t + LOGICO_SUFFIX: n for t, n in csv_rows.items()}
            for table, n in csv_rows.items():
                if table in zip_counts:
                    # Tabella presente in più ZIP (es. stessa tabella su sorgenti diverse)
                    zip_counts[table] += n
                    zip_source[table] += f" + {zf_name}"
                else:
                    zip_counts[table] = n
                    zip_source[table] = zf_name

        # Excel per SAP delle condizioni (listini e sconti, righe dati nel modello) e dell'origine preferenziale
        for xf_name in xlsx_files:
            is_origin = zip_stem(xf_name) == ORIGIN_XLSX
            table = ORIGIN_TABLE if is_origin else CONDITION_XLSX[zip_stem(xf_name)]
            n = (count_origin_rows if is_origin else count_condition_rows)(os.path.join(EXCEL_DIR, xf_name))
            zip_counts[table] = zip_counts.get(table, 0) + n
            zip_source[table] = (zip_source[table] + " + " if table in zip_source else "") + "excel/" + xf_name

        # ── 3. Costruisci report di quadratura ───────────────────────────────
        # Considera tutte le tabelle presenti in almeno uno dei due insiemi
        all_tables = sorted(set(raw_counts.keys()) | set(zip_counts.keys()))

        report_rows = []
        n_ok = n_diff = n_missing_zip = n_missing_raw = 0

        for table in all_tables:
            raw_n = raw_counts.get(table)
            zip_n = zip_counts.get(table)
            src   = zip_source.get(table, "")
            excl  = excluded_counts.get(table, 0)

            if raw_n is None:
                # Tabella nel ZIP ma non in raw — anomalia
                status = "SOLO_ZIP"
                n_missing_raw += 1
            elif zip_n is None and excl and raw_n == excl:
                # Nessuna riga nello ZIP perché tutte escluse di proposito (es. BP tutti già in SAP)
                status = f"OK ({excl} esclusi)"
                n_ok += 1
            elif zip_n is None:
                # Tabella in raw ma non in nessun ZIP — normale per tabelle non esportate
                status = "NON_ESPORTATA"
            elif raw_n - excl == zip_n:
                status = (f"OK ({excl} esclusi)" if excl > 0 else f"OK ({-excl} aggiunti)") if excl else "OK"
                n_ok += 1
            else:
                diff = zip_n - (raw_n - excl)
                status = f"DIFF ({diff:+d})"
                n_diff += 1

            report_rows.append({
                "tabella":    table,
                "raw_count":  raw_n if raw_n is not None else "",
                "zip_count":  zip_n if zip_n is not None else "",
                "esclusi":    excl or "",
                "stato":      status,
                "zip_source": src,
            })

        # ── 4. Log ───────────────────────────────────────────────────────────
        sep      = "=" * 80
        sep_thin = "-" * 80
        log.info(sep)
        log.info("  REPORT QUADRATURA  raw <-> ZIP")
        log.info(sep_thin)
        log.info("  %-40s %10s %10s  %s", "Tabella", "raw", "ZIP", "Stato")
        log.info("  %s", sep_thin)

        for r in report_rows:
            if "NON_ESPORTATA" in r["stato"]:
                continue  # non mostra le tabelle non esportate nel log principale
            log.info(
                "  %-40s %10s %10s  %s",
                r["tabella"], str(r["raw_count"]), str(r["zip_count"]), r["stato"]
            )

        log.info(sep_thin)
        log.info("  Tabelle OK:          %d", n_ok)
        if n_diff:
            log.warning("  Tabelle con diff:    %d  ← VERIFICARE", n_diff)
        else:
            log.info("  Tabelle con diff:    %d", n_diff)
        if n_missing_raw:
            log.warning("  Solo nel ZIP:        %d  ← ANOMALIA", n_missing_raw)
        log.info(sep)

        # ── 5. Scrivi CSV di riepilogo ───────────────────────────────────────
        # utf-8-sig (con BOM): Excel riconosce la codifica e mostra correttamente i caratteri
        fields = ["tabella", "raw_count", "zip_count", "esclusi", "stato", "zip_source"]
        write_xlsx(REPORT_FILE, [("quadratura", fields, [[r.get(f, "") for f in fields] for r in report_rows])])

        log.info("  Report Excel scritto: %s", REPORT_FILE)

        if n_diff > 0:
            log.warning(
                "  *** ATTENZIONE: %d tabelle hanno un numero di record "
                "diverso tra raw e ZIP — verificare i log degli step di export.",
                n_diff
            )

    finally:
        conn.close()

    log.info("=== reconcile_zip completato ===")


if __name__ == "__main__":
    main()
