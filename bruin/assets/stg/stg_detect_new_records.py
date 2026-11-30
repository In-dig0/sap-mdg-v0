""" @bruin
name: stg.detect_new_records
type: python
description: >
  Confronta le tabelle raw (dati ERP) con le corrispondenti tabelle stg
  per rilevare nuovi record ad ogni run.
  Logica: record presenti in raw ma assenti in stg (per chiave k) → INSERT con _status='NEW'.
  I record restano NEW fino a revisione manuale dall'utente.
  Le colonne chiave sono rilevate automaticamente dal suffisso (k) nel nome.
  Coordinate bancarie dei fornitori (06a S_SUPP_BANK#ZBP_AppoggioBanca_STG, 05a
  S_SUPPL_BANK#ZBP_AddAppoggioBanca_STG): solo le banche estere (BANKS <> IT) dei fornitori
  (LIFNR) non ancora presenti nella STG, con _status='NEW'; i fornitori già nella STG (qualunque
  stato) non sono toccati. Poiché le righe STG di un fornitore sostituiscono tutte le sue
  coordinate dell'ERP, per un fornitore con banche estere e italiane vengono copiate tutte.
depends:
  - ingestion.ingest_others_to_stg
  - stg.add_str_suppl3
@bruin """

import os
import sys
import re
import logging
import psycopg2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG  # noqa: E402

# Coppie (raw_table, stg_table) da confrontare
# Nota: i nomi sono case-sensitive e vanno tra virgolette doppie in PG
TABLE_PAIRS = [
    (
        'raw',  'S_SUPPL_GEN#ZBP_DatiGenerali',
        'stg',  'S_SUPPL_GEN#ZBP_DatiGenerali_STG',
    ),
    (
        'raw',  'S_CUST_GEN#ZBP-DatiGenerali',
        'stg',  'S_CUST_GEN#ZBP_DatiGenerali_STG',
    ),
    (
        'raw',  'S_CUST_GEN#ZDM-DatiGenerali',
        'stg',  'S_CUST_GEN#ZDM_DatiGenerali_STG',
    ),
    (
        'raw',  'S_SUPPL_GEN#ZDM_DatiGenerali',
        'stg',  'S_SUPPL_GEN#ZDM_DatiGenerali_STG',
    ),
]


# Coordinate bancarie dei fornitori: (tabella raw, tabella STG); solo banche estere
BANK_PAIRS = [
    ("S_SUPP_BANK#ZBP_AppoggioBanca",    "S_SUPP_BANK#ZBP_AppoggioBanca_STG"),
    ("S_SUPP_BANK#ZBP_AddAppoggioBanca", "S_SUPPL_BANK#ZBP_AddAppoggioBanca_STG"),
]
BANK_LIFNR = "LIFNR(k/*)"
BANK_BANKS = "BANKS(k/*)"


def q(name: str) -> str:
    """Virgolette doppie per identificatori PostgreSQL."""
    return '"' + name.replace('"', '""') + '"'


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def get_key_columns(cur, schema: str, table: str) -> list[str]:
    """
    Recupera le colonne chiave della tabella (quelle con '(k' nel nome).
    Le cerca prima in stg, poi in raw se stg non le ha.
    """
    cur.execute("""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
    """, (schema, table))
    all_cols = [r[0] for r in cur.fetchall()]
    key_cols = [c for c in all_cols if re.search(r"\(.*?k.*?\)", c)]
    return key_cols


def get_stg_columns(cur, stg_schema: str, stg_table: str) -> list[str]:
    """Ritorna tutte le colonne della tabella stg (esclude le colonne audit)."""
    cur.execute("""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
    """, (stg_schema, stg_table))
    return [
        r[0] for r in cur.fetchall()
        if not r[0].startswith("_")
    ]


def insert_new_records(cur, raw_schema: str, raw_table: str,
                        stg_schema: str, stg_table: str,
                        key_cols: list[str], stg_cols: list[str]) -> int:
    """
    Step 1: inserisce in stg i record presenti in raw ma assenti in stg
    per chiave, con _status='NEW'.
    Solo le colonne presenti in entrambe le tabelle vengono copiate.
    """
    raw_fqt = f'{raw_schema}.{q(raw_table)}'
    stg_fqt = f'{stg_schema}.{q(stg_table)}'

    # Colonne disponibili in raw
    cur.execute("""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
    """, (raw_schema, raw_table))
    raw_cols_set = {r[0] for r in cur.fetchall()}

    # Intersezione: colonne presenti in entrambe (escludendo audit)
    common_cols = [c for c in stg_cols if c in raw_cols_set]

    if not common_cols:
        log.warning(f"  Nessuna colonna comune tra {raw_table} e {stg_table} — skip.")
        return 0

    # Condizione NOT EXISTS: record in raw senza corrispondenza in stg
    not_exists_cond = " AND ".join(
        f'stg.{q(k)} = raw.{q(k)}'
        for k in key_cols
    )

    col_list     = ", ".join(q(c) for c in common_cols)
    col_list_raw = ", ".join(f'raw.{q(c)}' for c in common_cols)

    source_value = f"{raw_schema}.{raw_table}"

    sql = f"""
        INSERT INTO {stg_fqt} ({col_list}, "_source", "_status", "_loaded_at")
        SELECT {col_list_raw}, %s, 'NEW', NOW()
        FROM {raw_fqt} raw
        WHERE NOT EXISTS (
            SELECT 1 FROM {stg_fqt} stg
            WHERE {not_exists_cond}
        )
    """
    cur.execute(sql, (source_value,))
    return cur.rowcount


def ensure_audit_columns(cur, stg_schema: str, stg_table: str):
    """Aggiunge _source, _status, _loaded_at se non esistono."""
    fqt = f'{stg_schema}.{q(stg_table)}'
    cur.execute(f"ALTER TABLE {fqt} ADD COLUMN IF NOT EXISTS \"_source\" TEXT")
    cur.execute(f"ALTER TABLE {fqt} ADD COLUMN IF NOT EXISTS \"_status\" TEXT DEFAULT 'EXISTS'")
    cur.execute(f"ALTER TABLE {fqt} ADD COLUMN IF NOT EXISTS \"_loaded_at\" TIMESTAMPTZ")


def process_pair(conn, raw_schema: str, raw_table: str,
                  stg_schema: str, stg_table: str):
    raw_fqt = f'{raw_schema}.{q(raw_table)}'
    stg_fqt = f'{stg_schema}.{q(stg_table)}'
    log.info(f"=== {raw_fqt}  →  {stg_fqt} ===")

    with conn.cursor() as cur:
        # Flusso non caricato in questo ambiente (es. DM06-02b): niente da confrontare
        cur.execute("SELECT to_regclass(%s), to_regclass(%s)", (raw_fqt, stg_fqt))
        raw_ok, stg_ok = cur.fetchone()
        if not raw_ok or not stg_ok:
            log.warning(f"  Tabella {'raw' if not raw_ok else 'stg'} non trovata — skip.")
            return

        # Sicurezza: assicura che le colonne audit esistano
        ensure_audit_columns(cur, stg_schema, stg_table)
        conn.commit()

        # Recupera chiavi da stg (hanno il suffisso (k))
        key_cols = get_key_columns(cur, stg_schema, stg_table)
        if not key_cols:
            # Fallback: cerca le chiavi in raw
            key_cols = get_key_columns(cur, raw_schema, raw_table)
        if not key_cols:
            log.warning(f"  Nessuna colonna chiave trovata — skip.")
            return
        log.info(f"  Chiavi: {key_cols}")

        # Recupera colonne stg (senza audit)
        stg_cols = get_stg_columns(cur, stg_schema, stg_table)

        # Inserisce in stg i record presenti in raw ma assenti in stg (per chiave),
        # con _status='NEW'. I record restano NEW fino a revisione manuale.
        n_new = insert_new_records(
            cur, raw_schema, raw_table,
            stg_schema, stg_table,
            key_cols, stg_cols,
        )
        log.info(f"  Nuovi record inseriti (NEW): {n_new}")

        conn.commit()


def insert_new_foreign_banks(conn, raw_table: str, stg_table: str):
    """
    Copia in stg le coordinate bancarie dei fornitori con almeno una banca estera
    (BANKS <> IT) e senza righe nella STG: le banche estere e, se il fornitore ne ha, anche
    quelle italiane (le righe STG sostituiscono tutte le coordinate ERP del fornitore).
    _source dal file di origine (raw), _status='NEW'.
    """
    raw_fqt, stg_fqt = f"raw.{q(raw_table)}", f"stg.{q(stg_table)}"
    log.info(f"=== {raw_fqt}  →  {stg_fqt} (banche estere) ===")
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s), to_regclass(%s)", (raw_fqt, stg_fqt))
        raw_ok, stg_ok = cur.fetchone()
        if not raw_ok or not stg_ok:
            log.warning(f"  Tabella {'raw' if not raw_ok else 'stg'} non trovata — skip.")
            return
        cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = 'raw' "
                    "AND table_name = %s", (raw_table,))
        raw_cols = {r[0] for r in cur.fetchall()}
        cols = [c for c in get_stg_columns(cur, "stg", stg_table) if c in raw_cols]
        lifnr, banks = q(BANK_LIFNR), q(BANK_BANKS)
        col_list = ", ".join(q(c) for c in cols)
        cur.execute(f"""
            INSERT INTO {stg_fqt} ({col_list}, "_source", "_status", "_loaded_at")
            SELECT {", ".join(f"raw.{q(c)}" for c in cols)}, raw."_source", 'NEW', NOW()
            FROM {raw_fqt} raw
            WHERE TRIM(raw.{lifnr}) IN (
                      SELECT TRIM(r.{lifnr}) FROM {raw_fqt} r
                      WHERE UPPER(TRIM(COALESCE(r.{banks}, ''))) NOT IN ('', 'IT'))
              AND NOT EXISTS (SELECT 1 FROM {stg_fqt} s WHERE TRIM(s.{lifnr}) = TRIM(raw.{lifnr}))
            ON CONFLICT DO NOTHING
            RETURNING TRIM({lifnr})
        """)
        new_lifnr = [r[0] for r in cur.fetchall()]
        log.info(f"  Nuove coordinate bancarie inserite (NEW): {len(new_lifnr)} "
                 f"di {len(set(new_lifnr))} fornitori")
    conn.commit()


def main():
    conn = get_connection()
    try:
        for raw_schema, raw_table, stg_schema, stg_table in TABLE_PAIRS:
            process_pair(conn, raw_schema, raw_table, stg_schema, stg_table)
        for raw_table, stg_table in BANK_PAIRS:
            insert_new_foreign_banks(conn, raw_table, stg_table)
    finally:
        conn.close()
    log.info("=== detect_new_records completato ===")


if __name__ == "__main__":
    main()
