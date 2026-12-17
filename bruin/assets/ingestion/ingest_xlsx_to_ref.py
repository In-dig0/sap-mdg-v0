""" @bruin
name: ingestion.ingest_xlsx_to_ref
type: python
depends:
  - setup.pipeline_run_open   # se il run viene rifiutato (altro run in corso) non si carica nulla
  - setup.backup_output       # backup dell'output del run precedente prima di riscriverlo
description: >
  Legge tutti i file XLSX da /project/datalake/in_source_sap/,
  carica ogni foglio nello schema ref di PostgreSQL.
  Nome tabella = nome file XLSX senza estensione.
  Nomi colonne = intestazioni originali invariate (virgolette doppie).
  Colonne audit: _source TEXT, _loaded_at TIMESTAMPTZ.
  Alcuni export SAP (es. SAP_EXPORT_LAGP) hanno date e ore scritte come testo in celle numeriche, che
  openpyxl non legge: in quel caso il file è riletto con quelle celle come testo.
  Strategia: TRUNCATE + INSERT (full-refresh, i dati SAP sono stabili).
@bruin """

import os
import sys
import re
import io
import logging
import zipfile
from datetime import datetime, timezone

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG, IN_SAP  # noqa: E402

INBOUND_PATH = IN_SAP
REF_SCHEMA   = "ref"


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def ensure_table(cur, schema: str, table: str, col_names: list):
    """Crea la tabella se non esiste, aggiunge colonne mancanti, TRUNCATE."""
    fqt = f'{schema}.{q(table)}'

    col_defs = ",\n    ".join(f"{q(c)} TEXT" for c in col_names)
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {fqt} (
            {col_defs},
            "_source" TEXT,
            "_loaded_at"   TIMESTAMPTZ
        )
    """)

    # Schema evolution
    cur.execute("""
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
    """, (schema, table))
    existing = {r[0] for r in cur.fetchall()}

    for col in col_names:
        if col not in existing:
            cur.execute(f"ALTER TABLE {fqt} ADD COLUMN IF NOT EXISTS {q(col)} TEXT")
            log.info(f"    + Colonna aggiunta: {col}")
    for col, ctype in [("_source", "TEXT"), ("_loaded_at", "TIMESTAMPTZ")]:
        if col not in existing:
            cur.execute(f"ALTER TABLE {fqt} ADD COLUMN IF NOT EXISTS {q(col)} {ctype}")

    # TRUNCATE totale (dati SAP sono stabili, full-refresh)
    cur.execute(f'TRUNCATE TABLE {fqt}')
    log.info(f"    Tabella {fqt} svuotata (TRUNCATE)")


def ingest_df(cur, schema: str, table: str,
              df: pd.DataFrame, xlsx_name: str) -> int:
    if df.empty:
        log.warning("    Foglio vuoto, skip.")
        return 0

    fqt     = f'{schema}.{q(table)}'
    now_utc = datetime.now(timezone.utc)
    df_ins  = df.copy()
    df_ins["_source"] = xlsx_name
    df_ins["_loaded_at"]   = now_utc

    col_list = ", ".join(q(c) for c in df_ins.columns)
    sql      = f"INSERT INTO {fqt} ({col_list}) VALUES %s"
    rows     = [tuple(r) for r in df_ins.itertuples(index=False, name=None)]

    execute_values(cur, sql, rows, page_size=500)
    return len(rows)


CELL_RE   = re.compile(rb"<c\b([^>]*)>(\s*<v>)([^<]+)(</v>)")
NUMBER_RE = re.compile(rb"\s*[-+]?(\d+\.?\d*|\.\d+)([eE][-+]?\d+)?\s*")


def repair_numeric_cells(xlsx_path: str) -> tuple[io.BytesIO, int]:
    """Copia in memoria dell'xlsx con le celle numeriche dal valore non numerico trasformate in testo."""
    fixed = 0

    def repair(m):
        nonlocal fixed
        attrs, start, value, end = m.groups()
        if re.search(rb'\bt="(?!n")', attrs) or NUMBER_RE.fullmatch(value):
            return m.group(0)
        fixed += 1
        attrs = attrs.replace(b' t="n"', b"")
        return b"<c" + attrs + b' t="str">' + start + value + end

    buf = io.BytesIO()
    with zipfile.ZipFile(xlsx_path) as src, zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as dst:
        for item in src.infolist():
            data = src.read(item)
            if item.filename.startswith("xl/worksheets/") and item.filename.endswith(".xml"):
                data = CELL_RE.sub(repair, data)
            dst.writestr(item.filename, data)
    buf.seek(0)
    return buf, fixed


def read_first_sheet(xlsx_path: str) -> pd.DataFrame:
    """Primo foglio, tutto testo; se ci sono celle numeriche non valide il file è riparato in memoria."""
    options = dict(sheet_name=0, dtype=str, keep_default_na=False)
    try:
        return pd.read_excel(xlsx_path, **options)
    except ValueError as e:
        repaired, n = repair_numeric_cells(xlsx_path)
        if not n:
            raise
        log.warning(f"  [FORMATO] {n} celle numeriche con valore non numerico lette come testo ({e})")
        return pd.read_excel(repaired, **options)


def process_xlsx(xlsx_path: str, conn):
    xlsx_name  = os.path.basename(xlsx_path)
    table_name = os.path.splitext(xlsx_name)[0]
    log.info(f"=== XLSX: {xlsx_name} ===")
    log.info(f"  Tabella: {REF_SCHEMA}.{q(table_name)}")

    # Leggi tutti i fogli — per file SAP di solito è uno solo
    xls = pd.ExcelFile(xlsx_path)
    log.info(f"  Fogli trovati: {xls.sheet_names}")

    # Usa il primo foglio
    df = read_first_sheet(xlsx_path)

    # Nomi colonna originali (strip spazi)
    col_names = [c.strip() for c in df.columns]
    df.columns = col_names

    log.info(f"  Righe: {len(df)} | Colonne: {len(df.columns)}")
    log.info(f"  Colonne: {col_names}")

    with conn.cursor() as cur:
        ensure_table(cur, REF_SCHEMA, table_name, col_names)
        n = ingest_df(cur, REF_SCHEMA, table_name, df, xlsx_name)
        conn.commit()

    log.info(f"  Inseriti: {n} record in {REF_SCHEMA}.{q(table_name)}")
    return n


def main():
    if not os.path.isdir(INBOUND_PATH):
        raise FileNotFoundError(f"Cartella inbound non trovata: {INBOUND_PATH}")

    xlsx_files = sorted([
        os.path.join(INBOUND_PATH, f)
        for f in os.listdir(INBOUND_PATH)
        if f.lower().endswith((".xlsx", ".xls"))
    ])

    if not xlsx_files:
        log.warning(f"Nessun file XLSX in {INBOUND_PATH}")
        return

    log.info(f"XLSX da processare: {len(xlsx_files)}")
    conn = get_connection()
    try:
        for xlsx_path in xlsx_files:
            process_xlsx(xlsx_path, conn)
    finally:
        conn.close()

    log.info("=== Ingestion XLSX completata ===")


if __name__ == "__main__":
    main()
