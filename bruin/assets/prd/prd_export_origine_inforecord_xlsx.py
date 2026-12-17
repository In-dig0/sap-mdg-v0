""" @bruin
name: prd.export_origine_inforecord_xlsx
type: python
description: >
  Genera l'Excel per l'aggiornamento massivo in SAP dell'origine preferenziale negli info record acquisti
  (tabella EINA), da raw.ORIGINE_MERCI_2026_2027_ENTRATE_2025 (dichiarazioni dei fornitori).
  Colonne, come nel foglio di caricamento MASS_Integrazione_EINA:
    - EINA-INFNR, EINA-LIFNR: info record e fornitore di ref.SAP_EXPORT_EINA per BP SAP e materiale
      (con l'opzione del run "Codice BP originale" LIFNR resta COD_FORN); EINA-MATNR: CODMAT;
    - EINA-RUECK: ZC se ORIGINE_UE = YES (o SI) o NO e VERIFICA_DDT è vuoto, altrimenti ZB;
    - EINA-URZTP: fisso 1; EINA-URZNR: Y se YES, N se NO, vuoto se DDT;
    - EINA-URZDT: SCADENZA_VALIDITA' come testo nel formato gg.mm.aaaa (es. 31.12.2027);
    - EINA-URZLA, EINA-URZZT: PAESE_DI_ORIGNE se è un codice paese SAP (SAP_EXPORT_T005S), altrimenti vuoto.
  Escluse (discarded/ORIGINE_MERCI_2026_2027_ENTRATE_2025_discarded.xlsx): righe con ORIGINE_UE diverso da YES, SI, NO,
  DDT; fornitore senza BP (CK568), materiale (CK569) o coppia (CK570) senza info record in SAP; righe
  ripetute per lo stesso info record (CK572, precedenza YES, NO, DDT). Senza info record la riga non è aggiornabile:
  resta esclusa anche con il flag "Escludi dall'output" spento.
  Output: out_source_mdg/excel/MASS_Integrazione_EINA_MDGOUT_<YYYYMMDD_HHMI>.xlsx
depends:
  - ingestion.ingest_zip_to_raw
  - ingestion.ingest_xlsx_to_ref
@bruin """

import os
import sys
import logging
import psycopg2
from openpyxl import Workbook, load_workbook
from openpyxl.cell import WriteOnlyCell

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "stg"))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from ck_query_lib import ORIGIN_REQUIRED, ORIGIN_TABLE, origin_rows_sql, q, table_exists
from prd_discard_lib import add_discards, flush_discards, reset_discards
from prd_output_lib import excel_output_path, original_codes, remove_previous_excel
from mdg_env import DB_CONFIG  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

OUTPUT_STEM = "MASS_Integrazione_EINA"
OUTPUT_NAME = f"{OUTPUT_STEM}.xlsx"   # nome base: in uscita con il suffisso _MDGOUT_ del run
HEADER = ["EINA-INFNR", "EINA-LIFNR", "EINA-MATNR", "EINA-RUECK", "EINA-URZTP", "EINA-URZNR", "EINA-URZDT",
          "EINA-URZLA", "EINA-URZZT"]
DATE_FORMAT = "%d.%m.%Y"   # EINA-URZDT, scritta come testo (es. 31.12.2027)
URZNR = {"YES": "Y", "NO": "N"}
AUDIT_COLS = {"_source", "_loaded_at"}


def count_rows(path: str) -> int:
    """Righe dati dell'Excel (esclusa l'intestazione), per la quadratura."""
    wb = load_workbook(path, read_only=True)
    try:
        return sum(1 for row in wb.worksheets[0].iter_rows(min_row=2, values_only=True) if row and row[0])
    finally:
        wb.close()


def discard_reason(row: dict) -> tuple | None:
    """(controllo, motivo) se la riga non va nell'Excel, altrimenti None."""
    if not row["valida"]:
        return "", f"ORIGINE_UE [{row['origine']}] diversa da YES, NO, DDT"
    if row["bp"] is None:
        return "CK568", "Fornitore senza codice SAP in SAP_EXPORT_BUT000"
    if not row["mat_ok"]:
        return "CK569", "Materiale senza info record acquisti in SAP_EXPORT_EINA"
    if row["infnr"] is None:
        return "CK570", "Coppia fornitore / materiale senza info record acquisti in SAP_EXPORT_EINA"
    if row["n_dup"] > 1:
        return "CK572", "Riga ripetuta per lo stesso info record: usata quella con precedenza YES, NO, DDT"
    return None


def output_row(row: dict, legacy_codes: bool) -> list:
    country = row["paese"] if row["paese_ok"] else ""
    declared = row["origine"] in URZNR
    return [row["infnr"], row["cod_forn"] if legacy_codes else row["lifnr"], row["codmat"],
            "ZC" if declared and not row["verifica"] else "ZB",
            "1", URZNR.get(row["origine"], ""),
            row["data_ok"].strftime(DATE_FORMAT) if row["data_ok"] else "", country, country]


def write_output(rows: list) -> str:
    wb = Workbook(write_only=True)
    ws = wb.create_sheet("MASS_EINA")
    for i in range(len(HEADER)):
        ws.column_dimensions["ABCDEFGHI"[i]].width = 18
    ws.freeze_panes = "A2"

    def cell(value):
        c = WriteOnlyCell(ws, value=value if value != "" else None)
        c.number_format = "@"   # testo: i codici mantengono gli zeri iniziali
        return c

    ws.append([cell(h) for h in HEADER])
    for row in rows:
        ws.append([cell(v) for v in row])
    path = excel_output_path(OUTPUT_NAME)
    wb.save(path)
    return path


def main():
    # Rimossi a ogni run: se oggi mancano i dati non deve restare il file di un run precedente
    remove_previous_excel(OUTPUT_NAME)
    reset_discards([ORIGIN_TABLE])
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            missing = [f"{s}.{t}" for s, t in ORIGIN_REQUIRED if not table_exists(cur, s, t)]
            if missing:
                log.warning("Tabelle non caricate (%s) — %s non generato.", ", ".join(missing), OUTPUT_NAME)
                return
            cur.execute("""SELECT column_name FROM information_schema.columns
                           WHERE table_schema = 'raw' AND table_name = %s ORDER BY ordinal_position""", (ORIGIN_TABLE,))
            raw_cols = [c for c, in cur.fetchall() if c not in AUDIT_COLS]
            cur.execute(f"""SELECT s.*, {", ".join("r." + q(c) for c in raw_cols)}
                            FROM ({origin_rows_sql(cur)}) s JOIN raw.{q(ORIGIN_TABLE)} r ON r.ctid = s.rid
                            ORDER BY s.rn""")
            names = [d[0] for d in cur.description][:-len(raw_cols)]
            data = [(dict(zip(names, r)), r[-len(raw_cols):]) for r in cur.fetchall()]
    finally:
        conn.close()

    out, discarded, legacy = [], {}, original_codes()
    for row, raw in data:
        reason = discard_reason(row)
        if reason:
            discarded.setdefault(reason, []).append(raw)
        else:
            out.append(output_row(row, legacy))
    for (check_id, reason), rows in sorted(discarded.items()):
        add_discards(ORIGIN_TABLE, raw_cols, rows, check_id, reason)
    flush_discards()
    n_disc = sum(map(len, discarded.values()))
    if not out:
        log.warning("Nessuna riga da esportare (%d escluse) — %s non generato.", n_disc, OUTPUT_NAME)
        return
    path = write_output(out)
    log.info("  ✓  %s  (%d righe, %d escluse)", path, len(out), n_disc)


if __name__ == "__main__":
    main()
