""" @bruin
name: prd.export_clasmat_ibp_zip
type: python
description: >
  Genera l'archivio ZIP integrativo della classificazione dei materiali per IBP (flusso DM02A_MM-Clasmat),
  dal file Classificazione_IBP.xlsx di in_source_others (stg."Classificazione_IBP", ricaricata dal
  file a ogni run). Per ogni materiale (colonna PRODUCT(k/*), senza righe vuote né doppioni) una riga in:
    - S_CLF_MAT_KSSK_HEAD  (assegnazione del materiale alla classe ZINTEGRATION)
    - S_CLF_MAT_AUSP_CHAR  (caratteristica SY_EXPORT_IBP = 1)
  Tutti i materiali del file sono esportati, qualunque sia lo stato (MMSTA): nessun controllo.
  Se il file Excel manca, lo ZIP non viene creato e quello di un run precedente viene rimosso.
  Output: /project/datalake/out_source_mdg/DM02A_MM-Clasmat_IBP_MDGOUT_<YYYYMMDD_HHMI>.zip
depends:
  - ingestion.ingest_others_to_stg
@bruin """

import os
import io
import csv
import sys
import zipfile
import logging
import psycopg2

sys.path.insert(0, os.path.dirname(__file__))
from prd_output_lib import output_zip_path, remove_previous_zips

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG, OUT_MDG  # noqa: E402

OUTPUT_DIR = OUT_MDG
ZIP_STEM   = "DM02A_MM-Clasmat_IBP"        # nome base: in uscita con il suffisso _MDGOUT_ del run
STG_TABLE  = "Classificazione_IBP"         # nome del file Excel senza estensione
MATERIAL   = "PRODUCT(k/*)"
KLART, CLASSNUM, KEYDATE = "001", "ZINTEGRATION", "20260101"
CHARACT, POSNR, VALUE    = "SY_EXPORT_IBP", "001", "1"

HEAD_COLS = ["KLART(k/*)", "CLASSNUM(k/*)", "PRODUCT(k/*)", "STATU(*)", "STDCL", "KEYDATE",
             "NO_DEFAULT_VALUES", "CHANGENUMBER"]
CHAR_COLS = ["KLART(k/*)", "CLASSNUM(k/*)", "PRODUCT(k/*)", "CHARACT(k/*)", "POSNR(k/*)", "VALUE_CHAR",
             "VALUE_CHAR_LONG", "VALUE_NEUTRAL", "VALUE_NEUTRAL_LONG", "INHERITED"]


def get_materials(cur) -> list[str]:
    """Materiali del file Excel, distinti e in ordine; lista vuota se la tabella o la colonna non c'è."""
    cur.execute("SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'stg' AND table_name = %s", (STG_TABLE,))
    cols = {r[0] for r in cur.fetchall()}
    if not cols:
        log.info('stg."%s" non trovata (file %s.xlsx assente).', STG_TABLE, STG_TABLE)
        return []
    if MATERIAL not in cols:
        log.error('stg."%s": manca la colonna "%s" — verificare l\'intestazione del file.', STG_TABLE, MATERIAL)
        return []
    cur.execute(f'SELECT DISTINCT TRIM("{MATERIAL}") FROM stg."{STG_TABLE}" '
                f"WHERE COALESCE(TRIM(\"{MATERIAL}\"), '') <> '' ORDER BY 1")
    return [r[0] for r in cur.fetchall()]


def build_zip(materials: list[str]) -> bytes:
    files = {
        "S_CLF_MAT_KSSK_HEAD": (HEAD_COLS, [(KLART, CLASSNUM, m, "1", "", KEYDATE, "", "") for m in materials]),
        "S_CLF_MAT_AUSP_CHAR": (CHAR_COLS, [(KLART, CLASSNUM, m, CHARACT, POSNR, VALUE, "", "", "", "")
                                            for m in materials]),
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for table, (cols, rows) in files.items():
            out = io.StringIO()
            writer = csv.writer(out, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
            writer.writerow(cols)
            writer.writerows(rows)
            zf.writestr(f"{table}.csv", out.getvalue().encode("utf-8"))
            log.info("  + %s: %d righe", table, len(rows))
    return buf.getvalue()


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            materials = get_materials(cur)
    finally:
        conn.close()
    source_name = f"{ZIP_STEM}.zip"
    if not materials:
        remove_previous_zips(OUTPUT_DIR, source_name)
        log.warning("Nessun materiale IBP da esportare — ZIP non generato.")
        return
    zip_bytes = build_zip(materials)
    output_path = output_zip_path(OUTPUT_DIR, source_name)
    with open(output_path, "wb") as f:
        f.write(zip_bytes)
    log.info("  ✓  %s  (%.1f KB)", output_path, len(zip_bytes) / 1024)
    log.info("=== export_clasmat_ibp_zip completato ===")


if __name__ == "__main__":
    main()
