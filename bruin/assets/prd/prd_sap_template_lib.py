"""
Modelli di importazione SAP delle condizioni (app "Gestisci prezzi - Vendite"): file XLSX con il foglio
"Dati condizione", righe di intestazione con i nomi tecnici dei campi (ConditionType, ConditionTable, ...)
e dati dalla riga successiva. I modelli sono in in_source_template (mdg_env.template_file), ad es.
Modello_ZPLT.xlsx, Modello_ZSPT.xlsx, Modello_ZSPG.xlsx, Modello_ZSPP.xlsx.

write_condition_xlsx copia il modello e scrive le righe del file per SAP a partire dalla prima riga
libera dopo i nomi tecnici, colonna per colonna in base al nome tecnico (non alla posizione): le
colonne del file che il modello non ha sono tralasciate (segnalate se hanno valori), quelle del
modello che il file non ha restano vuote. Valori scritti come testo (stile con formato "@" del
modello), così restano gli zeri iniziali e le date AAAAMMGG; valori vuoti: cella vuota.

Il file non è riscritto da openpyxl (che salva il testo come "stringhe in linea", senza
sharedStrings.xml, e con percorsi interni assoluti: l'importazione SAP lo rifiuta). Il modello è
copiato parte per parte invariato; cambiano solo il foglio "Dati condizione" (righe aggiunte e
dimensione) e xl/sharedStrings.xml (stringhe aggiunte), come quando si incollano i dati in Excel.
"""

import logging
import os
import posixpath
import re
import sys
import zipfile
from xml.sax.saxutils import escape

import openpyxl

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from prd_output_lib import excel_output_path, remove_previous_excel  # noqa: E402
from mdg_env import template_file  # noqa: E402

log = logging.getLogger(__name__)

DATA_SHEET = "Dati condizione"
FIRST_FIELD, RECORD_FIELD = "ConditionType", "ConditionRecord"


def template_name(condition_type: str) -> str:
    return f"Modello_{condition_type}.xlsx"


def condition_type(cols: list, rows: list, default: str) -> str:
    """Tipo condizione delle righe (colonna ConditionType della prima riga), altrimenti default."""
    if rows and FIRST_FIELD in cols and rows[0][cols.index(FIRST_FIELD)]:
        return str(rows[0][cols.index(FIRST_FIELD)]).strip()
    return default


def find_field_row(ws) -> tuple[int, dict]:
    """Riga dei nomi tecnici della tabella dati (l'ultima, tra le prime 30, con ConditionType e
    ConditionRecord: sopra c'è la tabella di esempio delle chiavi) e mappa nome -> colonna."""
    found = None
    for row in ws.iter_rows(min_row=1, max_row=30):
        names = {str(c.value).strip(): c.column for c in row if isinstance(c.value, str) and c.value.strip()}
        if FIRST_FIELD in names and RECORD_FIELD in names:
            found = (row[0].row, names)
    if not found:
        raise ValueError(f"riga dei nomi tecnici ({FIRST_FIELD} ... {RECORD_FIELD}) non trovata")
    return found


def align_missing_etag(cols: list) -> list:
    """
    Intestazione dei file dell'ERP senza la colonna ETag (sconti ZSPT): i dati ce l'hanno, tra
    ConditionIsScale e ConditionValidityStartDate, e l'ultima colonna dell'intestazione è senza nome.
    Restituisce i nomi corretti per le stesse posizioni; le altre intestazioni restano invariate.
    """
    if "ETag" in cols or "ConditionIsScale" not in cols or not cols or not str(cols[-1]).startswith("Unnamed"):
        return cols
    i = cols.index("ConditionIsScale") + 1
    return cols[:i] + ["ETag"] + cols[i:-1]


def column_letter(n: int) -> str:
    s = ""
    while n:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def sheet_part(zf: zipfile.ZipFile, sheet_name: str) -> str:
    """Percorso nello ZIP del foglio sheet_name (workbook.xml -> relazione -> file)."""
    wb = zf.read("xl/workbook.xml").decode("utf-8")
    m = re.search(r'<sheet\b[^>]*\bname="' + re.escape(escape(sheet_name, {'"': "&quot;"})) + r'"[^>]*/>', wb)
    if not m:
        raise ValueError(f"foglio '{sheet_name}' non trovato")
    rid = re.search(r'\br:id="([^"]+)"', m.group(0)).group(1)
    rels = zf.read("xl/_rels/workbook.xml.rels").decode("utf-8")
    rel = next(r for r in re.findall(r"<Relationship\b[^>]*/>", rels) if f'Id="{rid}"' in r)
    target = re.search(r'Target="([^"]+)"', rel).group(1)
    return target.lstrip("/") if target.startswith("/") else posixpath.normpath(posixpath.join("xl", target))


def text_style(sheet_xml: str, styles_xml: str) -> int:
    """Indice dello stile di cella con formato testo (numFmtId 49) del modello, preferendo quello delle
    celle chiave modificabili della tabella di esempio; 0 se non c'è."""
    xfs = re.search(r"<cellXfs\b[^>]*>(.*?)</cellXfs>", styles_xml, re.S)
    if not xfs:
        return 0
    text = [i for i, xf in enumerate(re.findall(r"<xf\b[^>]*?(?:/>|>.*?</xf>)", xfs.group(1), re.S))
            if 'numFmtId="49"' in xf]
    used = [int(x) for x in re.findall(r'<c r="[A-Z]+\d+" s="(\d+)"', sheet_xml)]
    for i in used:
        if i in text:
            return i
    return text[0] if text else 0


def write_condition_xlsx(condition_type: str, output_name: str, cols: list, rows: list) -> str | None:
    """
    Scrive le righe nel modello Modello_<condition_type>.xlsx e salva in out_source_mdg/excel come
    <output_name>_MDGOUT_..._<data>_<ora>.xlsx (output_name senza estensione, es. ZPLT_BO).
    Senza modello o senza righe il file non è scritto (e quello del run precedente è rimosso).
    Restituisce il percorso del file scritto, o None.
    """
    xlsx_name = f"{output_name}.xlsx"
    tname = template_name(condition_type)
    path = template_file(tname)
    if not path:
        remove_previous_excel(xlsx_name)
        log.info("  [EXCEL] %s non presente in in_source_template — Excel per SAP di %s non generato",
                 tname, output_name)
        return None
    if not rows:
        remove_previous_excel(xlsx_name)
        return None
    wb = openpyxl.load_workbook(path, read_only=True)
    if DATA_SHEET not in wb.sheetnames:
        wb.close()
        log.warning("  [EXCEL] %s senza il foglio '%s' — Excel per SAP di %s non generato",
                    tname, DATA_SHEET, output_name)
        remove_previous_excel(xlsx_name)
        return None
    field_row, field_col = find_field_row(wb[DATA_SHEET])
    wb.close()

    names = align_missing_etag(list(cols))
    targets = [(i, field_col.get(n)) for i, n in enumerate(names)]
    skipped = sorted({names[i] for i, col in targets if col is None
                      for r in rows if r[i] not in (None, "")})
    if skipped:
        log.warning("  [EXCEL] %s: colonne non presenti nel modello %s, valori tralasciati: %s",
                    output_name, tname, ", ".join(skipped))
    targets = sorted(((col, i) for i, col in targets if col is not None))
    letters = {col: column_letter(col) for col, _ in targets}

    with zipfile.ZipFile(path) as src:
        part = sheet_part(src, DATA_SHEET)
        sheet = src.read(part).decode("utf-8")
        styles = src.read("xl/styles.xml").decode("utf-8")
        has_sst = "xl/sharedStrings.xml" in src.namelist()
        sst = src.read("xl/sharedStrings.xml").decode("utf-8") if has_sst else None
        if sst is None:
            raise ValueError(f"{tname}: xl/sharedStrings.xml non presente nel modello")
        style = text_style(sheet, styles)

        # stringhe condivise: indici dopo quelle del modello
        n_old = len(re.findall(r"<si\b", sst))
        index, new_si, refs = {}, [], 0
        first = field_row + 1
        last_used = [int(r) for r in re.findall(r'<row r="(\d+)"', sheet)]
        if last_used and max(last_used) >= first:
            raise ValueError(f"{tname}: il foglio '{DATA_SHEET}' ha già righe dopo i nomi tecnici")
        out_rows = []
        for r, row in enumerate(rows):
            rn = first + r
            cells = []
            for col, i in targets:
                value = row[i]
                if value is None or value == "":
                    continue
                text = str(value)
                k = index.get(text)
                if k is None:
                    k = index[text] = n_old + len(new_si)
                    space = ' xml:space="preserve"' if text != text.strip() else ""
                    new_si.append(f"<si><t{space}>{escape(text)}</t></si>")
                refs += 1
                cells.append(f'<c r="{letters[col]}{rn}" s="{style}" t="s"><v>{k}</v></c>')
            if cells:
                out_rows.append(f'<row r="{rn}">{"".join(cells)}</row>')
        last_row = first + len(rows) - 1

        rows_xml = "".join(out_rows)
        if "</sheetData>" in sheet:
            sheet = sheet.replace("</sheetData>", rows_xml + "</sheetData>", 1)
        else:
            sheet = re.sub(r"<sheetData\s*/>", "<sheetData>" + rows_xml + "</sheetData>", sheet, count=1)
        sheet = re.sub(r'(<dimension ref="[A-Z]+\d+:[A-Z]+)\d+(")', rf"\g<1>{last_row}\g<2>", sheet, count=1)

        def bump(m):
            return f'{m.group(1)}"{int(m.group(2)) + (refs if m.group(1).strip().startswith("count") else len(new_si))}"'
        sst = re.sub(r'(\b(?:count|uniqueCount)=)"(\d+)"', bump, sst)
        sst = sst.replace("</sst>", "".join(new_si) + "</sst>", 1)

        out_path = excel_output_path(xlsx_name)
        with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as dst:
            for item in src.infolist():
                if item.filename == part:
                    data = sheet.encode("utf-8")
                elif item.filename == "xl/sharedStrings.xml":
                    data = sst.encode("utf-8")
                else:
                    data = src.read(item.filename)
                dst.writestr(item, data, compress_type=zipfile.ZIP_DEFLATED)
    log.info("  [EXCEL] %s: %d righe nel modello %s", out_path, len(rows), tname)
    return out_path


def count_condition_rows(path: str) -> int:
    """Righe dati (dopo la riga dei nomi tecnici) nel foglio dati di un Excel scritto da write_condition_xlsx."""
    wb = openpyxl.load_workbook(path, read_only=True)
    try:
        ws = wb[DATA_SHEET]
        field_row, _ = find_field_row(ws)
        return sum(1 for row in ws.iter_rows(min_row=field_row + 1, values_only=True)
                   if any(v not in (None, "") for v in row))
    finally:
        wb.close()
