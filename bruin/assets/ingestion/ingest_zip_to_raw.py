""" @bruin
name: ingestion.ingest_zip_to_raw
type: python
depends:
  - ingestion.ingest_xlsx_to_ref
description: >
  Legge tutti i file ZIP da /project/datalake/in_source_pprod/,
  estrae i CSV e li carica nello schema raw di PostgreSQL.
  Nome tabella = nome file CSV senza estensione e senza sottocartelle dello ZIP
  (virgolette doppie); le banche fornitori
  sono sempre caricate come S_SUPP_BANK#..., anche se l'ERP usa il nome SAP S_SUPPL_BANK#...
  (TABLE_PREFIX; l'export dei fornitori riscrive il nome SAP nello ZIP).
  I CSV dei contratti (DM14_CONTRATTI*.zip) hanno gli stessi nomi di quelli degli ordini di
  acquisto (S_EKKO, S_EKPO, ...) ma una struttura diversa: sono caricati in tabelle proprie
  con il suffisso #CONTRATTI (ZIP_TABLE_SUFFIX), es. raw."S_EKKO#CONTRATTI". Lo stesso per le
  giacenze logiche (DM23-STOCK-LOGICO.zip: S_MARA e S_MARD come i materiali), suffisso #LOGICO.
  Nomi colonne = intestazioni originali invariate (virgolette doppie).
  Colonne con (k) nel suffisso → UNIQUE INDEX sulla tabella.
  Duplicati su chiave: scartati e loggati prima dell'insert.
  Righe malformate (campi in eccesso o mancanti): scartate e loggate con numero riga.
  Codifica: UTF-8; i file non UTF-8 validi sono letti come Windows-1252 (es. 'Ø' nelle
  descrizioni materiali) e loggati. In raw, e quindi negli export, il testo è UTF-8.
  Caratteri non stampabili: rimossi e loggati.
  Codice materiale senza spazi iniziali e finali (TRIM_COLS): materiali DM03A, codici
  doganali S_MARITC, distinte base, info record acquisti. Il numero di valori corretti è loggato.
  Righe con un numero di campi diverso dall'intestazione (in eccesso o mancanti) non sono
  caricate; eccezione S_VBPA (TRAILING_SEPARATOR_TABLES, ordini di vendita), le cui righe hanno un
  separatore in più a fine riga: il campo finale, se vuoto, è tolto. Righe scartate e duplicati sono anche scritti in
  out_source_mdg/discarded/ingestione_scarti.xlsx (ZIP, CSV, TABELLA, RIGA, CHIAVE, MOTIVO, CONTENUTO),
  riscritto a ogni run (rimosso se non ci sono scarti).
  Colonne audit: _source TEXT, _loaded_at TIMESTAMPTZ.
  Strategia: DELETE selettivo per _source + INSERT. Le tabelle RECREATE_TABLES (giacenze fisiche) sono
  ricreate se le colonne del file sono cambiate e non contengono righe di altri ZIP.
@bruin """

import os
import re
import csv
import sys
import zipfile
import io
import logging
import warnings
from datetime import datetime, timezone

import pandas as pd
from openpyxl import Workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.utils import get_column_letter
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG, IN_PPROD, OUT_MDG  # noqa: E402

INBOUND_PATH = IN_PPROD
REJECTS_FILE = os.path.join(OUT_MDG, "discarded", "ingestione_scarti.xlsx")
REJECTS_HEADER = ["ZIP", "CSV", "TABELLA", "RIGA", "CHIAVE", "MOTIVO", "CONTENUTO"]
REJECTS: list[list] = []   # righe scartate in ingestione, scritte in REJECTS_FILE a fine run
RAW_SCHEMA   = "raw"

# Prefissi del nome CSV ricondotti al nome tabella usato da MDG: l'ERP chiama le banche
# fornitori S_SUPP_BANK#... (struttura SAP: S_SUPPL_BANK); se corregge il nome, le tabelle
# restano le stesse
TABLE_PREFIX = {"S_SUPPL_BANK#": "S_SUPP_BANK#"}

# ZIP i cui CSV hanno gli stessi nomi di quelli di un altro flusso con struttura diversa:
# inizio del nome ZIP -> suffisso aggiunto al nome tabella (es. S_EKKO -> S_EKKO#CONTRATTI,
# per non mescolare i contratti con gli ordini di acquisto di DM27_MM-OrdAcq)
# e S_MARA / S_MARD -> #LOGICO per le giacenze logiche, per non mescolarle con i materiali di DM03A
ZIP_TABLE_SUFFIX = {"DM14_CONTRATTI": "#CONTRATTI", "DM23-STOCK-LOGICO": "#LOGICO"}

# Tabelle il cui CSV ha nelle righe un ";" finale in più rispetto all'intestazione (difetto
# dell'estrazione ERP): il campo in eccesso è tolto, solo se vuoto, altrimenti la riga è scartata
TRAILING_SEPARATOR_TABLES = {"S_VBPA"}

# Tabelle ricreate se vuote e con colonne diverse da quelle del file: una vecchia estrazione di
# UBICAZIONI-F aveva altri nomi (MATNRS, LGPLAS, ...), che finirebbero nel CSV per SAP
RECREATE_TABLES = {"UBICAZIONI-B", "UBICAZIONI-F"}

# Colonne con il codice materiale da caricare senza spazi iniziali e finali (l'ERP
# riempie il codice con spazi fino a 20 caratteri): tabella raw -> colonne
MATERIAL_TABLES = ["S_MARA", "S_MAKT", "S_MARC", "S_MARD", "S_MARM", "S_MBEW", "S_MLAN",
                   "S_MVKE", "S_QMAT", "S_CLF_MAT_AUSP_CHAR", "S_CLF_MAT_AUSP_NUM",
                   "S_CLF_MAT_KSSK_HEAD"]                         # DM03A_MATERIALI
TRIM_COLS = {
    **{t: ["PRODUCT(k/*)"] for t in MATERIAL_TABLES},
    "S_MARITC":           ["MATNR(k/*)"],                         # DM03C codici doganali
    "S_BOM_HEADER":       ["MATNR(k/*)"],                         # distinte base
    "S_BOM_ITEM":         ["MATNR(k/*)", "IDNRK"],
    "S_EINA#INFORMATFOR": ["MATNR"],                              # info record acquisti
}


# ---------------------------------------------------------------------------
# Utility
# ---------------------------------------------------------------------------

def table_name_for(csv_filename: str, zip_name: str = "") -> str:
    """
    Nome della tabella raw per un CSV: nome file senza estensione e senza le eventuali
    sottocartelle dello ZIP (es. DM03A_MATERIALI/S_MARA.csv -> S_MARA), prefissi in TABLE_PREFIX,
    suffisso del flusso in ZIP_TABLE_SUFFIX (es. S_EKKO di DM14_CONTRATTI.zip -> S_EKKO#CONTRATTI).
    """
    name = os.path.splitext(os.path.basename(csv_filename))[0]
    for prefix, table_prefix in TABLE_PREFIX.items():
        if name.startswith(prefix):
            name = table_prefix + name[len(prefix):]
            break
    for zip_prefix, suffix in ZIP_TABLE_SUFFIX.items():
        if zip_name.upper().startswith(zip_prefix.upper()) and not name.endswith(suffix):
            name += suffix
            break
    return name


def trim_columns(df: pd.DataFrame, table: str) -> None:
    """Toglie gli spazi iniziali e finali dalle colonne TRIM_COLS della tabella (in place)."""
    for col in TRIM_COLS.get(table, []):
        if col not in df.columns:
            continue
        trimmed = df[col].str.strip()
        n = int((trimmed != df[col]).sum())
        df[col] = trimmed
        if n:
            log.info(f"     [TRIM] {col}: tolti spazi iniziali/finali da {n} valori")


def identify_keys(raw_cols: list) -> list:
    return [c.strip() for c in raw_cols if re.search(r"\(.*?k.*?\)", c.strip())]


def key_display_name(col: str) -> str:
    return re.sub(r"\(.*?\)", "", col).strip()


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


# ---------------------------------------------------------------------------
# Pulizia bytes: rimuove caratteri non stampabili e non UTF-8
# ---------------------------------------------------------------------------

def clean_bytes(raw_bytes: bytes, csv_filename: str) -> bytes:
    """
    1. Decodifica con UTF-8; se il file non è UTF-8 valido lo decodifica come
       Windows-1252 (codifica dei file dell'ERP con caratteri speciali, es. 'Ø').
       I byte non definiti in Windows-1252 diventano U+FFFD (invece di crashare).
    2. Rimuove caratteri di controllo non stampabili (eccetto
       tab, newline, carriage return che sono legittimi nei CSV).
    3. Logga la codifica usata e quante sostituzioni sono avvenute.
    """
    try:
        text_raw = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        text_raw = raw_bytes.decode("cp1252", errors="replace")
        n_special = sum(1 for b in raw_bytes if b >= 0x80)
        log.warning(
            f"    [CODIFICA] {csv_filename}: non UTF-8, letto come Windows-1252 "
            f"({n_special} caratteri non ASCII convertiti in UTF-8)"
        )
    text_clean = text_raw

    # Rimuovi caratteri di controllo non stampabili (U+0000-U+001F esclusi
    # \t=0x09, \n=0x0A, \r=0x0D che sono legittimi nei CSV)
    non_printable = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
    matches = non_printable.findall(text_clean)
    if matches:
        unique_chars = set(repr(c) for c in matches)
        text_clean = non_printable.sub("", text_clean)
        log.warning(
            f"    [PULIZIA] {csv_filename}: rimossi {len(matches)} caratteri "
            f"non stampabili/non UTF-8: {unique_chars}"
        )

    # Controlla se ci sono stati replacement U+FFFD (byte non decodificabili)
    replacements = text_clean.count("\ufffd")
    if replacements > 0:
        log.warning(
            f"    [PULIZIA] {csv_filename}: {replacements} byte non decodificabili "
            f"sostituiti con carattere di replacement (U+FFFD)"
        )

    return text_clean.encode("utf-8")


# ---------------------------------------------------------------------------
# Lettura CSV con intercettazione righe malformate
# ---------------------------------------------------------------------------

class BadLineCollector:
    """Collector che intercetta i warning di pandas sulle righe malformate."""
    def __init__(self, csv_filename: str):
        self.csv_filename = csv_filename
        self.bad_lines    = []

    def warn(self, msg):
        self.bad_lines.append(msg)
        log.warning(
            f"    [RIGA SKIPPATA] {self.csv_filename}: {msg}"
        )


def drop_trailing_separator(clean: bytes, csv_filename: str) -> bytes:
    """Toglie l'ultimo campo, se vuoto, dalle righe con un campo in più dell'intestazione."""
    rows = list(csv.reader(io.StringIO(clean.decode("utf-8"), newline=""), delimiter=";"))
    if not rows:
        return clean
    expected, n = len(rows[0]), 0
    for row in rows[1:]:
        if len(row) == expected + 1 and not row[-1].strip():
            row.pop()
            n += 1
    if not n:
        return clean
    log.warning(f"    [SEPARATORE] {csv_filename}: tolto il separatore finale in eccesso da {n} righe")
    buf = io.StringIO()
    csv.writer(buf, delimiter=";", lineterminator="\r\n").writerows(rows)
    return buf.getvalue().encode("utf-8")


def scan_bad_lines(clean_bytes: bytes, csv_filename: str) -> list:
    """
    Pre-scansiona il CSV per trovare i record con un numero di campi diverso dall'header.
    I campi sono contati con il modulo csv (separatore ";", virgolette come pandas), così un
    ";" dentro un valore tra virgolette non è contato come separatore.
    Restituisce lista di dict con righe del file (prima e ultima), campi attesi/trovati e contenuto.
    """
    bad = []
    reader = csv.reader(io.StringIO(clean_bytes.decode("utf-8"), newline=""), delimiter=";")
    header = next(reader, None)
    if not header:
        return bad
    expected = len(header)
    start = reader.line_num + 1
    for row in reader:
        end = reader.line_num
        # righe vuote o di soli spazi ignorate (pandas non le carica)
        if any(f.strip() for f in row) and len(row) != expected:
            line = ";".join(row)
            bad.append({
                "line_num":  start,
                "last_line": end,
                "expected":  expected,
                "found":     len(row),
                "preview":   line[:120] + ("..." if len(line) > 120 else ""),
            })
        start = end + 1
    return bad


def read_csv_safe(raw_bytes: bytes, csv_filename: str, zip_name: str = "", table: str = "") -> tuple:
    """
    Legge il CSV intercettando e loggando:
    - Righe malformate (numero campi diverso dall'header), con numero riga e preview: non
      caricate, sia con campi in eccesso sia con campi mancanti (pandas le completerebbe con
      valori vuoti, spostando di colonna i valori successivi)
    - Byte non UTF-8 e caratteri non stampabili (clean_bytes)
    Restituisce (df, n_bad_lines).
    """
    # Step 1: pulizia byte
    clean = clean_bytes(raw_bytes, csv_filename)
    if table in TRAILING_SEPARATOR_TABLES:
        clean = drop_trailing_separator(clean, csv_filename)

    # Step 2: pre-scansione per identificare righe malformate con dettaglio
    bad_lines = scan_bad_lines(clean, csv_filename)
    if bad_lines:
        for b in bad_lines:
            log.error(
                f"    [RIGA SCARTATA] {csv_filename} "
                f"riga {b['line_num']}: "
                f"attesi {b['expected']} campi, trovati {b['found']} | "
                f"contenuto: {b['preview']}"
            )
        log.error(
            f"    [RIEPILOGO] {csv_filename}: {len(bad_lines)} righe scartate "
            f"per formato non valido"
        )
        REJECTS.extend(
            [zip_name, csv_filename, table, b["line_num"], "",
             f"Scartata: attesi {b['expected']} campi, trovati {b['found']}", b["preview"]]
            for b in bad_lines
        )

    # Step 3: lettura CSV senza le righe malformate (righe del file, 0 = intestazione).
    # Sopprimo il ParserWarning di pandas: le righe sono già state loggiate da scan_bad_lines
    skip = sorted({n - 1 for b in bad_lines for n in range(b["line_num"], b["last_line"] + 1)})
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", pd.errors.ParserWarning)
        df = pd.read_csv(
            io.BytesIO(clean),
            sep=";",
            encoding="utf-8",
            dtype=str,
            keep_default_na=False,
            skiprows=skip or None,
            on_bad_lines="skip",  # skip silenzioso: il log lo gestiamo noi
        )

    return df, len(bad_lines)


# ---------------------------------------------------------------------------
# DDL e gestione tabella
# ---------------------------------------------------------------------------

def drop_if_outdated(cur, schema: str, table: str, raw_cols: list, zip_name: str):
    """Elimina la tabella se ha colonne diverse dal file e non contiene righe di altri ZIP."""
    cur.execute("""
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position
    """, (schema, table))
    existing = [r[0] for r in cur.fetchall() if r[0] not in ("_source", "_loaded_at")]
    if not existing or existing == raw_cols:
        return
    fqt = f'{schema}.{q(table)}'
    cur.execute(f'SELECT EXISTS (SELECT 1 FROM {fqt} WHERE "_source" IS DISTINCT FROM %s)', (zip_name,))
    if not cur.fetchone()[0]:
        cur.execute(f"DROP TABLE {fqt}")
        log.info(f"    Tabella {fqt} ricreata: colonne diverse da quelle del file")


def ensure_table(cur, schema: str, table: str,
                 raw_cols: list, key_cols: list, zip_name: str):
    fqt = f'{schema}.{q(table)}'
    if table in RECREATE_TABLES:
        drop_if_outdated(cur, schema, table, raw_cols, zip_name)

    col_defs = ",\n    ".join(f"{q(c)} TEXT" for c in raw_cols)
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {fqt} (
            {col_defs},
            "_source" TEXT,
            "_loaded_at"  TIMESTAMPTZ
        )
    """)

    cur.execute("""
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
    """, (schema, table))
    existing = {r[0] for r in cur.fetchall()}

    for col in raw_cols:
        if col not in existing:
            cur.execute(f"ALTER TABLE {fqt} ADD COLUMN IF NOT EXISTS {q(col)} TEXT")
            log.info(f"    + Colonna aggiunta: {col}")
    for col, ctype in [("_source", "TEXT"), ("_loaded_at", "TIMESTAMPTZ")]:
        if col not in existing:
            cur.execute(f"ALTER TABLE {fqt} ADD COLUMN IF NOT EXISTS {q(col)} {ctype}")

    if key_cols:
        safe_name = re.sub(r"[^a-z0-9]", "_", table.lower())[:40]
        idx_name  = f"uidx_{safe_name}_key"
        key_defs  = ", ".join(q(c) for c in key_cols)
        cur.execute(f"""
            CREATE UNIQUE INDEX IF NOT EXISTS {q(idx_name)}
            ON {fqt} ({key_defs}, "_source")
        """)

    cur.execute(f'DELETE FROM {fqt} WHERE "_source" = %s', (zip_name,))
    deleted = cur.rowcount
    if deleted > 0:
        log.info(f"    Rimossi {deleted} record precedenti di '{zip_name}'")


# ---------------------------------------------------------------------------
# Deduplicazione e insert
# ---------------------------------------------------------------------------

def deduplicate(df: pd.DataFrame, key_cols: list) -> tuple:
    if not key_cols:
        return df, pd.DataFrame()
    dupes_mask = df.duplicated(subset=key_cols, keep="first")
    return df[~dupes_mask].copy(), df[dupes_mask].copy()


def ingest_csv(cur, schema: str, table: str,
               df: pd.DataFrame, key_cols: list, zip_name: str) -> tuple:
    if df.empty:
        log.warning("    CSV vuoto, skip.")
        return 0, 0

    df_clean, df_dupes = deduplicate(df, key_cols)
    discarded = len(df_dupes)

    if discarded > 0:
        key_display = [key_display_name(k) for k in key_cols]
        for _, row in df_dupes.iterrows():
            key_values = {kd: row.get(ko, "?")
                          for kd, ko in zip(key_display, key_cols)}
            log.error(
                f"    [SCARTATO] Duplicato su chiave {key_values} "
                f"— tabella {schema}.{q(table)}"
            )
            REJECTS.append([zip_name, "", table, "",
                            " | ".join(f"{k}={v}" for k, v in key_values.items()),
                            "Duplicato sulla chiave: caricata solo la prima riga", ""])

    if df_clean.empty:
        log.warning("    Nessun record da inserire dopo deduplicazione.")
        return 0, discarded

    fqt     = f'{schema}.{q(table)}'
    now_utc = datetime.now(timezone.utc)
    df_ins  = df_clean.copy()
    df_ins["_source"] = zip_name
    df_ins["_loaded_at"]  = now_utc

    col_list = ", ".join(q(c) for c in df_ins.columns)
    # execute_values interpreta % come format character psycopg2.
    # Se nomi di tabella/colonna contengono %, vanno escaped come %%.
    # Sostituiamo tutti i % nel template TRANNE il segnaposto %s finale.
    sql_raw  = f"INSERT INTO {fqt} ({col_list}) VALUES %s"
    # Escapa i % che non sono seguiti da 's' (il placeholder VALUES %s)
    import re as _re
    sql_safe = _re.sub(r'%(?!s(?:\s|$))', '%%', sql_raw)
    rows     = [tuple(r) for r in df_ins.itertuples(index=False, name=None)]

    execute_values(cur, sql_safe, rows, page_size=500)
    return len(rows), discarded


# ---------------------------------------------------------------------------
# Elaborazione ZIP
# ---------------------------------------------------------------------------

def process_zip(zip_path: str, conn):
    zip_name   = os.path.basename(zip_path)
    total_ins  = 0
    total_disc = 0
    total_bad  = 0

    log.info(f"=== ZIP: {zip_name} ===")

    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_files = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        log.info(f"  CSV trovati: {len(csv_files)}")

        for csv_filename in csv_files:
            table_name = table_name_for(csv_filename, zip_name)
            log.info(f"  -> {csv_filename}")
            log.info(f"     Tabella: {RAW_SCHEMA}.{q(table_name)}")

            with zf.open(csv_filename) as f:
                raw_bytes = f.read()

            # Lettura sicura con pulizia e intercettazione righe malformate
            df, n_bad = read_csv_safe(raw_bytes, csv_filename, zip_name, table_name)

            raw_cols = [c.strip() for c in df.columns]
            df.columns = raw_cols
            trim_columns(df, table_name)
            key_cols = identify_keys(raw_cols)

            log.info(f"     Righe valide: {len(df)} | Colonne: {len(df.columns)}")
            log.info(f"     Chiavi: {key_cols}")
            if n_bad > 0:
                log.warning(f"     Righe skippate per formato non valido: {n_bad}")

            with conn.cursor() as cur:
                ensure_table(cur, RAW_SCHEMA, table_name,
                             raw_cols, key_cols, zip_name)
                ins, disc = ingest_csv(cur, RAW_SCHEMA, table_name,
                                       df, key_cols, zip_name)
                conn.commit()

            total_ins  += ins
            total_disc += disc
            total_bad  += n_bad

            parts = [f"inseriti={ins}"]
            if disc > 0:
                parts.append(f"duplicati scartati={disc}")
            if n_bad > 0:
                parts.append(f"righe malformate skippate={n_bad}")
            log.info(f"     {' | '.join(parts)}")

    log.info(
        f"  Riepilogo '{zip_name}': "
        f"inseriti={total_ins} | "
        f"duplicati={total_disc} | "
        f"righe_malformate={total_bad}"
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def write_rejects():
    """Scrive (o rimuove, se non ci sono scarti) il file delle righe scartate in ingestione."""
    for path in (REJECTS_FILE, REJECTS_FILE[:-len(".xlsx")] + ".csv"):   # anche il CSV delle versioni precedenti
        if os.path.exists(path):
            os.remove(path)
    if not REJECTS:
        return
    os.makedirs(os.path.dirname(REJECTS_FILE), exist_ok=True)
    # Tutti i valori come testo (i codici mantengono gli zeri iniziali)
    wb = Workbook(write_only=True)
    ws = wb.create_sheet("ingestione_scarti")
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = f"A1:{get_column_letter(len(REJECTS_HEADER))}{len(REJECTS) + 1}"
    for i, w in enumerate([28, 36, 32, 8, 40, 60, 80], 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.append(REJECTS_HEADER)
    for row in REJECTS:
        ws.append([ILLEGAL_CHARACTERS_RE.sub("", str(v)) for v in row])
    wb.save(REJECTS_FILE)
    log.error(f"  [SCARTI INGESTIONE] {len(REJECTS)} righe scartate (formato non valido o duplicati): {REJECTS_FILE}")


def main():
    if not os.path.isdir(INBOUND_PATH):
        raise FileNotFoundError(f"Cartella inbound non trovata: {INBOUND_PATH}")

    zip_files = sorted([
        os.path.join(INBOUND_PATH, f)
        for f in os.listdir(INBOUND_PATH)
        if f.lower().endswith(".zip")
    ])

    if not zip_files:
        log.warning(f"Nessun file ZIP in {INBOUND_PATH}")
        write_rejects()
        return

    log.info(f"ZIP da processare: {len(zip_files)}")
    conn = get_connection()
    try:
        for zip_path in zip_files:
            process_zip(zip_path, conn)
    finally:
        conn.close()
    write_rejects()

    log.info("=== Ingestion completata ===")


if __name__ == "__main__":
    main()
