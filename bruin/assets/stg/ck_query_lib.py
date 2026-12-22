"""
Libreria comune per i controlli Python basati su una query (es. ordini di acquisto CK062-CK524,
società partner CK063, CK416, CK417).
Non è un asset Bruin — viene importata dagli asset ckNNN.

Il controllo esegue una query che restituisce una riga per oggetto controllato con le colonne
(source_table, object_key, message, zip_source): message NULL = Ok, altrimenti testo dell'errore,
scritto con la gravità del catalogo. Se una delle tabelle richieste non è caricata il controllo
viene saltato (il flusso può non essere presente in tutti gli ambienti).
"""

import os
import sys
import csv
import io
import zipfile
from collections import defaultdict
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from mdg_env import DB_CONFIG, IN_PPROD  # noqa: E402


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def table_exists(cur, schema: str, table: str) -> bool:
    cur.execute("SELECT to_regclass(%s)", (f"{schema}.{q(table)}",))
    return cur.fetchone()[0] is not None


def material_in_sap_sql(cur, tables: dict) -> str | None:
    """
    Query dei controlli "materiale già migrato in SAP" (CK525, CK527-CK531): per ogni tabella
    caricata di tables = {tabella: (object_key, materiale, divisione o None, filtro o None)}
    il materiale (con la divisione, se indicata e valorizzata) deve essere in
    ref.SAP_EXPORT_MARC. Confronto senza spazi iniziali e finali; None se nessuna tabella
    è caricata. Join sugli insiemi distinti (hash join): una NOT EXISTS correlata per riga
    diventa lentissima con le distinte base (centinaia di migliaia di righe x tutto MARC).
    """
    parts = []
    for table, (key, mat, plant, where) in tables.items():
        if not table_exists(cur, "raw", table):
            continue
        if plant:
            found = f"CASE WHEN {plant} IS NULL THEN mm.matnr IS NOT NULL ELSE mp.matnr IS NOT NULL END"
            joins = (f"LEFT JOIN sap_mat mm ON mm.matnr = TRIM({mat})\n"
                     f"LEFT JOIN sap_marc mp ON mp.matnr = TRIM({mat}) AND mp.werks = TRIM({plant})")
            label = f"'Materiale [' || TRIM({mat}) || '] divisione [' || COALESCE(TRIM({plant}), '') || ']'"
        else:
            found = "mm.matnr IS NOT NULL"
            joins = f"LEFT JOIN sap_mat mm ON mm.matnr = TRIM({mat})"
            label = f"'Materiale [' || TRIM({mat}) || ']'"
        parts.append(f"""
SELECT '{table}', {key},
       CASE WHEN NOT ({found})
            THEN {label} || ' non presente in SAP (SAP_EXPORT_MARC): la migrazione darebbe errore'
       END,
       x."_source",
       {label} || ' presente in SAP'
FROM raw."{table}" x
{joins}
{"WHERE " + where if where else ""}""")
    if not parts:
        return None
    return ('WITH sap_marc AS (SELECT DISTINCT TRIM("MATNR") AS matnr, TRIM("WERKS") AS werks '
            'FROM ref."SAP_EXPORT_MARC"),\n'
            '     sap_mat AS (SELECT DISTINCT matnr FROM sap_marc)' + "\nUNION ALL".join(parts))


# Tempo di consegna assente nell'info record e nel materiale (CK516 e prd.export_inforecord_zip):
# valore riconoscibile scritto in APLFZ nel file per SAP, altrimenti l'info record è respinto
LEAD_TIME_PLACEHOLDER = "999"
LEAD_TIME_TABLES = ("S_EINE#INFORDATIACQ", "S_EINA#INFORMATFOR", "S_MARC")
_NO_LEAD_TIME = r"'^0*([.,]0*)?$'"   # vuoto o zero (000, 0, 0.0)


def lead_time_missing_sql(cur) -> str:
    """
    Una riga per ogni riga di S_EINE con materiale e divisione noti, colonne
    (infnr, ekorg, esokz, werks, matnr, src, forza). forza = APLFZ e PLIFZ vuoti o zero; PLIFZ
    è quello di ref.SAP_EXPORT_MARC o, se la coppia materiale/divisione non c'è, di raw.S_MARC.
    """
    if table_exists(cur, "ref", "SAP_EXPORT_MARC"):
        sap_cte = """SELECT DISTINCT ON (TRIM("MATNR"), TRIM("WERKS"))
                            TRIM("MATNR") AS matnr, TRIM("WERKS") AS werks, TRIM("PLIFZ") AS plifz
                     FROM ref."SAP_EXPORT_MARC" ORDER BY 1, 2"""
    else:
        sap_cte = "SELECT NULL::text AS matnr, NULL::text AS werks, NULL::text AS plifz WHERE FALSE"
    return f"""
WITH sap AS ({sap_cte}),
     erp AS (SELECT DISTINCT ON (TRIM("PRODUCT(k/*)"), TRIM("WERKS(k/*)"))
                    TRIM("PRODUCT(k/*)") AS matnr, TRIM("WERKS(k/*)") AS werks, TRIM("PLIFZ") AS plifz
             FROM raw."S_MARC" ORDER BY 1, 2)
SELECT e."INFNR(k/*)" AS infnr, e."EKORG(k/*)" AS ekorg, e."ESOKZ(k/*)" AS esokz, e."WERKS(k)" AS werks,
       TRIM(a."MATNR") AS matnr, e."_source" AS src,
       COALESCE(TRIM(e."APLFZ"), '') ~ {_NO_LEAD_TIME}
       AND CASE WHEN s.matnr IS NOT NULL THEN COALESCE(s.plifz, '') ELSE COALESCE(m.plifz, '') END
           ~ {_NO_LEAD_TIME} AS forza
FROM raw."S_EINE#INFORDATIACQ" e
JOIN raw."S_EINA#INFORMATFOR" a ON a."INFNR(k/*)" = e."INFNR(k/*)"
LEFT JOIN sap s ON s.matnr = TRIM(a."MATNR") AND s.werks = TRIM(e."WERKS(k)")
LEFT JOIN erp m ON m.matnr = TRIM(a."MATNR") AND m.werks = TRIM(e."WERKS(k)")
WHERE s.matnr IS NOT NULL OR m.matnr IS NOT NULL"""


# Info record cliente-materiale: cliente in SAP (CK532, CK534, prd.export_custmat_zip)
CUSTMAT_TABLE = "S_CUSTMAT#INFORMATFOR"
CUSTMAT_VIA = {1: "codice BP", 2: "chiave di ricerca BU_SORT2", 3: "chiave di ricerca BU_SORT1"}


def custmat_customer_sql() -> str:
    """
    Una riga per ogni CUSTOMER distinto di S_CUSTMAT#INFORMATFOR (senza spazi), colonne
    (cust, partners, n, via): BP di ref.SAP_EXPORT_BUT000 trovati con il criterio più forte,
    nell'ordine codice BP (PARTNER, via 1), BU_SORT2 (vecchio codice cliente/DM, via 2),
    BU_SORT1 (via 3). n = numero di BP trovati (0 = non in SAP, >1 = ambiguo).
    """
    return f"""
WITH b AS (SELECT DISTINCT TRIM("PARTNER") AS partner, NULLIF(TRIM("BU_SORT2"), '') AS s2,
                  NULLIF(TRIM("BU_SORT1"), '') AS s1
           FROM ref."SAP_EXPORT_BUT000"),
     c AS (SELECT DISTINCT TRIM("CUSTOMER(k/*)") AS cust FROM raw."{CUSTMAT_TABLE}"),
     m AS (SELECT c.cust, b.partner, 1 AS via FROM c JOIN b ON b.partner = c.cust
           UNION ALL SELECT c.cust, b.partner, 2 FROM c JOIN b ON b.s2 = c.cust
           UNION ALL SELECT c.cust, b.partner, 3 FROM c JOIN b ON b.s1 = c.cust),
     best AS (SELECT cust, MIN(via) AS via FROM m GROUP BY cust)
SELECT c.cust, string_agg(DISTINCT m.partner, ', ' ORDER BY m.partner) AS partners,
       COUNT(DISTINCT m.partner) AS n, best.via
FROM c
LEFT JOIN best ON best.cust = c.cust
LEFT JOIN m ON m.cust = c.cust AND m.via = best.via
GROUP BY c.cust, best.via"""


CUSTMAT_KEY_COLS = ["SALESORGANIZATION(k/*)", "DISTRIBUTIONCHANNEL(k/*)", "CUSTOMER(k/*)", "MATERIAL(k/*)"]
CUSTMAT_KDMAT = "MATERIALBYCUSTOMER"           # codice materiale del cliente (KDMAT in SAP)
CUSTMAT_KNMT = "SAP_EXPORT_KNMT"               # info record cliente-materiale già in SAP
CUSTMAT_DUP_TABLE = "custmat_dup"              # tabella temporanea di custmat_duplicates()
INBOUND_PATH = IN_PPROD
# object_key degli info record cliente-materiale (valori come in raw): VKORG|VTWEG|CUSTOMER|MATERIAL
CUSTMAT_OBJECT_KEY = ('x."SALESORGANIZATION(k/*)" || \'|\' || x."DISTRIBUTIONCHANNEL(k/*)" || \'|\' '
                      '|| x."CUSTOMER(k/*)" || \'|\' || x."MATERIAL(k/*)"')


def _read_zip_csv(zip_path: str, csv_name: str) -> list[list[str]]:
    """Righe (intestazione compresa) del CSV csv_name dentro lo ZIP, anche in una sottocartella."""
    with zipfile.ZipFile(zip_path) as zf:
        names = [n for n in zf.namelist() if os.path.basename(n).lower() == csv_name.lower()]
        if not names:
            return []
        raw = zf.read(names[0])
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("cp1252")          # come l'ingestione: file non UTF-8 letti come Windows-1252
    return list(csv.reader(io.StringIO(text), delimiter=";"))


def custmat_duplicates(cur) -> int:
    """
    Chiavi duplicate degli info record cliente-materiale nei file in ingresso: l'ingestione carica
    in raw solo la prima riga di ogni chiave, le altre si leggono dallo ZIP (_source) in in_source_pprod.
    Crea la tabella temporanea custmat_dup (src, vkorg, vtweg, cust, matnr, n, variants): n = righe
    con la chiave, variants = valori distinti di MATERIALBYCUSTOMER nell'ordine del file.
    Chiavi senza spazi iniziali e finali. Restituisce il numero di chiavi duplicate.
    """
    cur.execute(f"""
        CREATE TEMP TABLE IF NOT EXISTS {CUSTMAT_DUP_TABLE}
            (src text, vkorg text, vtweg text, cust text, matnr text, n int, variants text)""")
    cur.execute(f"TRUNCATE {CUSTMAT_DUP_TABLE}")
    cur.execute(f'SELECT DISTINCT "_source" FROM raw."{CUSTMAT_TABLE}" WHERE "_source" IS NOT NULL')
    out = []
    for (src,) in cur.fetchall():
        path = os.path.join(INBOUND_PATH, src)
        if not os.path.isfile(path):
            print(f"[WARN] {path} non trovato: duplicati di {src} non verificabili")
            continue
        rows = _read_zip_csv(path, f"{CUSTMAT_TABLE}.csv")
        if not rows:
            continue
        header = [c.strip() for c in rows[0]]
        if any(c not in header for c in CUSTMAT_KEY_COLS + [CUSTMAT_KDMAT]):
            print(f"[WARN] {src}: colonne chiave o {CUSTMAT_KDMAT} assenti — duplicati non verificati")
            continue
        idx = [header.index(c) for c in CUSTMAT_KEY_COLS]
        kd = header.index(CUSTMAT_KDMAT)
        groups = defaultdict(list)
        for row in rows[1:]:
            if len(row) != len(header):      # righe malformate: scartate anche dall'ingestione
                continue
            groups[tuple(row[i].strip() for i in idx)].append(row[kd].strip())
        for key, kdmats in groups.items():
            if len(kdmats) > 1:
                variants = list(dict.fromkeys(kdmats))
                out.append((src, *key, len(kdmats), ", ".join(f"[{v}]" for v in variants)))
    if out:
        execute_values(cur, f"INSERT INTO {CUSTMAT_DUP_TABLE} VALUES %s", out)
    return len(out)


# Classificazione materiali (flusso DM02A_MM-Clasmat): tabelle raw e colonne chiave (k) di ognuna
CLASMAT_KEYS = {
    "S_CLF_MAT_KSSK_HEAD": ["KLART(k/*)", "CLASSNUM(k/*)", "PRODUCT(k/*)"],
    "S_CLF_MAT_AUSP_CHAR": ["KLART(k/*)", "CLASSNUM(k/*)", "PRODUCT(k/*)", "CHARACT(k/*)", "POSNR(k/*)"],
    "S_CLF_MAT_AUSP_NUM":  ["KLART(k/*)", "CLASSNUM(k/*)", "PRODUCT(k/*)", "CHARACT(k/*)", "POSNR(k/*)"],
}
CLASMAT_MATERIAL = "PRODUCT(k/*)"
CLASMAT_DUP_TABLE = "clasmat_dup"            # tabella temporanea di clasmat_duplicates()


def clasmat_object_key(table: str, alias: str = "x") -> str:
    """object_key di una riga di classificazione: colonne chiave senza spazi, separate da '|'."""
    return " || '|' || ".join(f'TRIM({alias}."{c}")' for c in CLASMAT_KEYS[table])


def clasmat_duplicates(cur) -> int:
    """
    Chiavi duplicate nei CSV della classificazione materiali: l'ingestione carica in raw solo la
    prima riga di ogni chiave, le altre si leggono dallo ZIP (_source) in in_source_pprod.
    Crea la tabella temporanea clasmat_dup (tbl, src, object_key, n). Valori senza spazi iniziali e
    finali, come in raw. Restituisce il numero di chiavi duplicate.
    """
    cur.execute(f"CREATE TEMP TABLE IF NOT EXISTS {CLASMAT_DUP_TABLE} (tbl text, src text, object_key text, n int)")
    cur.execute(f"TRUNCATE {CLASMAT_DUP_TABLE}")
    out = []
    for table, keys in CLASMAT_KEYS.items():
        if not table_exists(cur, "raw", table):
            continue
        cur.execute(f'SELECT DISTINCT "_source" FROM raw."{table}" WHERE "_source" IS NOT NULL')
        for (src,) in cur.fetchall():
            path = os.path.join(INBOUND_PATH, src)
            if not os.path.isfile(path):
                print(f"[WARN] {path} non trovato: duplicati di {table} non verificabili")
                continue
            rows = _read_zip_csv(path, f"{table}.csv")
            if not rows:
                continue
            header = [c.strip() for c in rows[0]]
            if any(c not in header for c in keys):
                print(f"[WARN] {src}/{table}: colonne chiave assenti — duplicati non verificati")
                continue
            idx = [header.index(c) for c in keys]
            counts = defaultdict(int)
            for row in rows[1:]:
                if len(row) != len(header):      # righe malformate: scartate anche dall'ingestione
                    continue
                counts["|".join(row[i].strip() for i in idx)] += 1
            out.extend((table, src, key, n) for key, n in counts.items() if n > 1)
    if out:
        execute_values(cur, f"INSERT INTO {CLASMAT_DUP_TABLE} VALUES %s", out)
    return len(out)


def custmat_in_sap_sql() -> str:
    """
    Info record cliente-materiale già presenti in SAP (ref.SAP_EXPORT_KNMT) sulla chiave del
    Migration Cockpit: stessi VKORG, VTWEG, KUNNR (CUSTOMER trascodificato con il BP SAP come in
    CK534, un solo BP) e MATNR. SAP rifiuta l'inserimento anche se KDMAT è diverso ("instance
    already exists"), quindi MATERIALBYCUSTOMER non è confrontato: kdmat è quello di SAP.
    Valori senza spazi iniziali e finali. Colonne: src (_source), object_key, cust, partner, kdmat.
    """
    return f"""
SELECT DISTINCT ON (x."_source", {CUSTMAT_OBJECT_KEY})
       x."_source" AS src, {CUSTMAT_OBJECT_KEY} AS object_key, c.cust, c.partners AS partner,
       TRIM(COALESCE(k."KDMAT", '')) AS kdmat
FROM raw."{CUSTMAT_TABLE}" x
JOIN ({custmat_customer_sql()}) c ON c.cust = TRIM(x."CUSTOMER(k/*)") AND c.n = 1
JOIN ref."{CUSTMAT_KNMT}" k
  ON TRIM(k."VKORG") = TRIM(x."SALESORGANIZATION(k/*)")
 AND TRIM(k."VTWEG") = TRIM(x."DISTRIBUTIONCHANNEL(k/*)")
 AND TRIM(k."KUNNR") = c.partners
 AND TRIM(k."MATNR") = TRIM(x."MATERIAL(k/*)")
ORDER BY x."_source", {CUSTMAT_OBJECT_KEY}, kdmat"""

# Ordini di acquisto (DM27): trascodifica del centro di costo DBCOGE in S_EKKN.KOSTL
PO_ACCOUNT_TABLE = "S_EKKN"
PO_ITEM_TABLE    = "S_EKPO"
CDC_TRASCO       = "SAP_TRASCO_CDC"     # COD_DBCOGE + DIV -> COD_SAP_DEF
PO_ACCOUNT_KEY   = ('x."EBELN(k/*)" || \'|\' || x."EBELP(k/*)" || \'|\' || x."ZEKKN(k/*)"')


# Ordini di acquisto (DM27): Incoterm vuoti di S_EKKO presi dall'anagrafica del fornitore
# (organizzazione acquisti del BP), in quest'ordine di priorità
PO_INCOTERM_BP_TABLES = ["S_SUPPL_PURCHASING#ZBP_OrganAcq", "S_SUPPL_PURCHASING#ZBP_AddOrganAcq"]


def po_bp_incoterms_sql(cur) -> str | None:
    """
    Incoterm del fornitore per organizzazione acquisti, dalle tabelle di PO_INCOTERM_BP_TABLES caricate
    (la prima che ha la coppia vince): colonne lifnr (codice del vecchio ERP), ekorg, inco1, inco2,
    src (nome breve della tabella, es. ZBP_OrganAcq). Solo righe con INCO1 valorizzato.
    None se nessuna tabella è caricata.
    """
    parts = [f"""SELECT {prio} AS prio, '{t.split('#')[-1]}' AS src, TRIM("LIFNR(k/*)") AS lifnr,
                        TRIM("EKORG(k/*)") AS ekorg, TRIM("INCO1") AS inco1, NULLIF(TRIM("INCO2"), '') AS inco2
                 FROM raw."{t}" WHERE COALESCE(TRIM("INCO1"), '') <> ''"""
             for prio, t in enumerate(PO_INCOTERM_BP_TABLES) if table_exists(cur, "raw", t)]
    if not parts:
        return None
    return f"""
SELECT DISTINCT ON (lifnr, ekorg) lifnr, ekorg, inco1, inco2, src
FROM ({' UNION ALL '.join(parts)}) b
ORDER BY lifnr, ekorg, prio"""


def po_cdc_sql() -> str:
    """
    Righe di S_EKKN con KOSTL valorizzato e la trascodifica del centro di costo DBCOGE nel codice SAP:
    ref.SAP_TRASCO_CDC con COD_DBCOGE = KOSTL e DIV = WERKS della posizione (S_EKPO, stessi EBELN e
    EBELP), valori senza spazi iniziali e finali. COD_SAP_DEF vuoto o con '?' (es. '??') non è una
    trascodifica valida. Colonne: src (_source), object_key (EBELN|EBELP|ZEKKN), kostl, werks
    (NULL se la posizione non esiste), n_rec (record di trascodifica trovati), n_sap (codici SAP
    validi distinti), sap (il codice SAP se è uno solo), sap_list.
    """
    return f"""
SELECT x."_source" AS src, {PO_ACCOUNT_KEY} AS object_key, TRIM(x."KOSTL") AS kostl, p.werks,
       COUNT(t.cod) AS n_rec,
       COUNT(DISTINCT t.cod) FILTER (WHERE t.valid) AS n_sap,
       CASE WHEN COUNT(DISTINCT t.cod) FILTER (WHERE t.valid) = 1
            THEN MIN(t.cod) FILTER (WHERE t.valid) END AS sap,
       STRING_AGG(DISTINCT t.cod, ', ') FILTER (WHERE t.valid) AS sap_list
FROM raw."{PO_ACCOUNT_TABLE}" x
LEFT JOIN (SELECT DISTINCT "_source" AS src, TRIM("EBELN(k/*)") AS ebeln, TRIM("EBELP(k/*)") AS ebelp,
                  TRIM("WERKS") AS werks
           FROM raw."{PO_ITEM_TABLE}") p
       ON p.src = x."_source" AND p.ebeln = TRIM(x."EBELN(k/*)") AND p.ebelp = TRIM(x."EBELP(k/*)")
LEFT JOIN (SELECT TRIM("COD_DBCOGE") AS kostl, TRIM("DIV") AS werks,
                  TRIM(COALESCE("COD_SAP_DEF", '')) AS cod,
                  TRIM(COALESCE("COD_SAP_DEF", '')) <> '' AND POSITION('?' IN "COD_SAP_DEF") = 0 AS valid
           FROM ref."{CDC_TRASCO}") t
       ON t.kostl = TRIM(x."KOSTL") AND t.werks = p.werks
WHERE TRIM(COALESCE(x."KOSTL", '')) <> ''
GROUP BY x."_source", {PO_ACCOUNT_KEY}, TRIM(x."KOSTL"), p.werks"""


def run_query_check(check_id: str, sql, required: list, category: str = "PO"):
    """
    required: tabelle necessarie come (schema, tabella); se ne manca una il controllo è saltato.
    sql: query con le colonne (source_table, object_key, message, zip_source), oppure funzione
         che riceve il cursore e restituisce la query (None = niente da controllare).
         Una quinta colonna facoltativa è il messaggio degli esiti Ok (vuota = "Ok").
    """
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(is_active, FALSE), severity FROM stg.check_catalog WHERE check_id = %s",
                        (check_id,))
            row = cur.fetchone()
            if not row or not row[0]:
                print(f"[SKIP] {check_id} disattivato nel catalogo")
                return
            severity = row[1] or "Error"
            missing = [f"{s}.{t}" for s, t in required if not table_exists(cur, s, t)]
            if missing:
                print(f"[SKIP] {check_id} — tabelle non caricate: {', '.join(missing)}")
                return

            cur.execute("SELECT run_id FROM stg.pipeline_runs WHERE status = 'running' ORDER BY started_at DESC LIMIT 1")
            run_id = cur.fetchone()[0]
            now = datetime.now(timezone.utc)

            if callable(sql):
                sql = sql(cur)
                if not sql:
                    print(f"[SKIP] {check_id} — nessuna tabella da controllare caricata")
                    return
            cur.execute(sql)
            results, n_err = [], 0
            for source_table, key, msg, source, *ok_msg in cur.fetchall():
                if msg:
                    n_err += 1
                    results.append((source_table, category, key, check_id, msg, severity, run_id, source, now))
                else:
                    results.append((source_table, category, key, check_id, (ok_msg or [None])[0] or "Ok", "Ok",
                                    run_id, source, now))

            if results:
                execute_values(cur, """
                    INSERT INTO stg.check_results (
                        source_table, category, object_key, check_id,
                        message, status, run_id, zip_source, created_at
                    ) VALUES %s
                """, results, page_size=500)
        conn.commit()
        print(f"[{'WARN' if n_err else 'OK'}] {check_id}: {len(results)} righe, {n_err} segnalazioni")
    finally:
        conn.close()


# Listini di vendita (condizioni di prezzo: ZPLT_BO.zip con ZPLT_BO.csv, articoli di Bologna, e
# ZPLT_FA.zip con ZPLT_FA.csv, articoli di Faenza, in euro; ZPLT_BO_USD.zip e ZPLT_FA_USD.zip, stessi
# listini in dollari, con il CSV dello stesso nome): tabelle raw con le
# colonne del modello SAP (senza colonne chiave marcate (k)). Controlli CK541-CK545 ed export
# prd.export_listini_zip. object_key = SalesOrganization|DistributionChannel|Material (senza spazi).
PRICE_TABLES = ["ZPLT_BO", "ZPLT_FA", "ZPLT_BO_USD", "ZPLT_FA_USD"]
PRICE_MATERIAL, PRICE_VKORG, PRICE_VTWEG, PRICE_UNIT, PRICE_AMOUNT, PRICE_TYPE, PRICE_CURRENCY = (
    "Material", "SalesOrganization", "DistributionChannel", "ConditionQuantityUnit", "ConditionRateValueText",
    "ConditionType", "TransactionCurrency")
PRICE_KEY_COLS = [PRICE_VKORG, PRICE_VTWEG, PRICE_MATERIAL]
# Unità di misura: codice interno di SAP_EXPORT_MARA (MEINS) -> codice esterno in italiano usato
# nei file di caricamento; le unità non elencate hanno lo stesso codice (es. M, KG)
UNIT_EXTERNAL = {"ST": "PZ", "L": "LT"}


def price_object_key(alias: str = "x") -> str:
    return " || '|' || ".join(f'COALESCE(TRIM({alias}."{c}"), \'\')' for c in PRICE_KEY_COLS)


def price_check_sql(cur, select_from: str) -> str | None:
    """
    Query di un controllo sui listini: select_from è la parte "SELECT ... FROM x ..." con alias x
    sulle righe del listino (colonne matnr, vkorg, vtweg, unit, amount, ctype, curr, già senza spazi) e il segnaposto
    {table} per il nome della tabella; UNION ALL su tutte le PRICE_TABLES caricate.
    None se nessun listino è caricato.
    """
    parts = []
    for table in PRICE_TABLES:
        if not table_exists(cur, "raw", table):
            continue
        parts.append(f"""
SELECT * FROM (
    WITH x AS (SELECT p."_source", {price_object_key("p")} AS object_key,
                      COALESCE(TRIM(p."{PRICE_MATERIAL}"), '') AS matnr,
                      COALESCE(TRIM(p."{PRICE_VKORG}"), '') AS vkorg,
                      COALESCE(TRIM(p."{PRICE_VTWEG}"), '') AS vtweg,
                      COALESCE(TRIM(p."{PRICE_UNIT}"), '') AS unit,
                      COALESCE(TRIM(p."{PRICE_AMOUNT}"), '') AS amount,
                      COALESCE(TRIM(p."{PRICE_TYPE}"), '') AS ctype,
                      COALESCE(TRIM(p."{PRICE_CURRENCY}"), '') AS curr
               FROM raw.{q(table)} p)
    {select_from.replace("{table}", table)}
) s""")
    return "\nUNION ALL".join(parts) if parts else None


# ---------------------------------------------------------------------------
# Sconti cliente (condizione ZSPT): ZSPT_BO.zip e ZSPT_FA.zip, articoli di Bologna e di Faenza, con il
# CSV dello stesso nome. Tabella condizioni 902 = conto cliente (Customer), 901 = destinatario merci
# (ShipToParty). Controlli CK546-CK548, export prd.export_sconti_zip.
# ---------------------------------------------------------------------------
DISCOUNT_TABLES = ["ZSPT_BO", "ZSPT_FA"]
DISC_VKORG, DISC_VTWEG, DISC_SHIPTO, DISC_CUSTOMER, DISC_TYPE = (
    "SalesOrganization", "DistributionChannel", "ShipToParty", "Customer", "ConditionType")
DISCOUNT_KEY_COLS = [DISC_VKORG, DISC_VTWEG, DISC_SHIPTO, DISC_CUSTOMER]
# Partner trascodificati nel BP SAP (BU_SORT2 di SAP_EXPORT_BUT000) e descrizione nei messaggi
DISCOUNT_PARTNERS = {DISC_SHIPTO: "destinatario merci", DISC_CUSTOMER: "conto cliente"}


def discount_amount_col(cur, table: str) -> str:
    """
    Colonna dell'importo dello sconto. Nei file dell'ERP l'intestazione non ha la colonna ETag (i dati
    sì, tra ConditionIsScale e ConditionValidityStartDate): da lì in poi ogni valore è sotto la colonna
    successiva e l'importo finisce sotto ConditionRateValueUnit. Con ETag nell'intestazione l'importo
    è in ConditionRateValueText.
    """
    cur.execute("""SELECT 1 FROM information_schema.columns
                   WHERE table_schema = 'raw' AND table_name = %s AND column_name = 'ETag'""", (table,))
    return "ConditionRateValueText" if cur.fetchone() else "ConditionRateValueUnit"


def discount_object_key(alias: str = "x") -> str:
    return " || '|' || ".join(f'COALESCE(TRIM({alias}."{c}"), \'\')' for c in DISCOUNT_KEY_COLS)


def discount_tables(cur) -> list:
    return [t for t in DISCOUNT_TABLES if table_exists(cur, "raw", t)]


def discount_rows_sql(cur, table: str, alias: str = "p") -> str:
    """SELECT delle righe di uno sconto, colonne normalizzate senza spazi (senza FROM finale: alias p)."""
    return (f'SELECT {alias}."_source", {discount_object_key(alias)} AS object_key, '
            f'COALESCE(TRIM({alias}."{DISC_VKORG}"), \'\') AS vkorg, '
            f'COALESCE(TRIM({alias}."{DISC_VTWEG}"), \'\') AS vtweg, '
            f'COALESCE(TRIM({alias}."{DISC_SHIPTO}"), \'\') AS shipto, '
            f'COALESCE(TRIM({alias}."{DISC_CUSTOMER}"), \'\') AS customer, '
            f'COALESCE(TRIM({alias}."{discount_amount_col(cur, table)}"), \'\') AS amount, '
            f'COALESCE(TRIM({alias}."{DISC_TYPE}"), \'\') AS ctype '
            f'FROM raw.{q(table)} {alias}')


def discount_check_sql(cur, select_from: str) -> str | None:
    """
    Query di un controllo sugli sconti ZSPT, come price_check_sql: select_from con alias x sulle righe
    (colonne object_key, vkorg, vtweg, shipto, customer, amount, ctype) e segnaposto {table};
    UNION ALL su tutte le DISCOUNT_TABLES caricate. None se nessun file è caricato.
    """
    parts = [f"""
SELECT * FROM (
    WITH x AS ({discount_rows_sql(cur, table)})
    {select_from.replace("{table}", table)}
) s""" for table in discount_tables(cur)]
    return "\nUNION ALL".join(parts) if parts else None


# ---------------------------------------------------------------------------
# Sconti cliente / gruppo prezzi materiale (ZSPG) e cliente / materiale (ZSPP): ZSPG_ZSPP_BO.zip e
# ZSPG_ZSPP_FA.zip, con il CSV dello stesso nome. Tabelle condizioni: ZSPG 930 = conto cliente,
# 903 = destinatario merci; ZSPP 915 = conto cliente, 907 = destinatario merci. Le condizioni ZSPP a
# scaglioni hanno una riga di testata e righe di scaglione (ConditionIsScale = X) con lo stesso
# ConditionRecord e la stessa chiave. Controlli CK549-CK553, export prd.export_sconti_zspg_zspp_zip.
# ---------------------------------------------------------------------------
COND_TABLES = ["ZSPG_ZSPP_BO", "ZSPG_ZSPP_FA"]
COND_TYPES = ["ZSPG", "ZSPP"]          # un file di output per tipo condizione
COND_KONDM, COND_MATERIAL, COND_IS_SCALE, COND_SCALE_VALUE, COND_RECORD = (
    "MaterialPricingGroup", "Material", "ConditionIsScale", "ConditionScaleRateValue", "ConditionRecord")
COND_KEY_COLS = [DISC_TYPE, DISC_VKORG, DISC_VTWEG, DISC_SHIPTO, DISC_CUSTOMER, COND_KONDM, COND_MATERIAL]


def cond_object_key(alias: str = "x") -> str:
    return " || '|' || ".join(f'COALESCE(TRIM({alias}."{c}"), \'\')' for c in COND_KEY_COLS)


def cond_tables(cur) -> list:
    return [t for t in COND_TABLES if table_exists(cur, "raw", t)]


def cond_rows_sql(cur, table: str) -> str:
    """
    Una riga per condizione (righe di testata, non di scaglione), colonne normalizzate senza spazi:
    _source, object_key, ctype, vkorg, vtweg, shipto, customer, kondm, matnr, amount (valore della
    testata), scale_pos (valori positivi degli scaglioni, separati da virgola; NULL se nessuno).
    """
    t = f"raw.{q(table)}"
    amount = discount_amount_col(cur, table)
    return f"""
SELECT p."_source", {cond_object_key("p")} AS object_key,
       COALESCE(TRIM(p."{DISC_TYPE}"), '') AS ctype,
       COALESCE(TRIM(p."{DISC_VKORG}"), '') AS vkorg,
       COALESCE(TRIM(p."{DISC_VTWEG}"), '') AS vtweg,
       COALESCE(TRIM(p."{DISC_SHIPTO}"), '') AS shipto,
       COALESCE(TRIM(p."{DISC_CUSTOMER}"), '') AS customer,
       COALESCE(TRIM(p."{COND_KONDM}"), '') AS kondm,
       COALESCE(TRIM(p."{COND_MATERIAL}"), '') AS matnr,
       COALESCE(TRIM(p."{amount}"), '') AS amount,
       sc.scale_pos
FROM {t} p
LEFT JOIN (SELECT s."_source", s."{COND_RECORD}" AS rec,
                  string_agg(TRIM(s."{COND_SCALE_VALUE}"), ', ') AS scale_pos
           FROM {t} s
           WHERE COALESCE(TRIM(s."{COND_IS_SCALE}"), '') = 'X'
             AND CASE WHEN TRIM(s."{COND_SCALE_VALUE}") ~ '^-?[0-9]+(\\.[0-9]+)?$'
                      THEN TRIM(s."{COND_SCALE_VALUE}")::numeric > 0 END
           GROUP BY 1, 2) sc ON sc."_source" = p."_source" AND sc.rec = p."{COND_RECORD}"
WHERE COALESCE(TRIM(p."{COND_IS_SCALE}"), '') <> 'X'"""


def cond_check_sql(cur, select_from: str) -> str | None:
    """
    Query di un controllo su ZSPG / ZSPP, come price_check_sql: select_from con alias x sulle condizioni
    (colonne di cond_rows_sql) e segnaposto {table}; UNION ALL su tutte le COND_TABLES caricate.
    None se nessun file è caricato.
    """
    parts = [f"""
SELECT * FROM (
    WITH x AS ({cond_rows_sql(cur, table)})
    {select_from.replace("{table}", table)}
) s""" for table in cond_tables(cur)]
    return "\nUNION ALL".join(parts) if parts else None


def cond_who(alias: str = "x") -> str:
    """Descrizione della condizione nei messaggi: tipo, cliente o destinatario, gruppo prezzi o materiale, area."""
    return (f"{alias}.ctype || ' ' || CASE WHEN {alias}.customer <> '' THEN 'cliente [' || {alias}.customer "
            f"ELSE 'destinatario merci [' || {alias}.shipto END || '], ' "
            f"|| CASE WHEN {alias}.ctype = 'ZSPG' THEN 'gruppo prezzi [' || {alias}.kondm "
            f"ELSE 'materiale [' || {alias}.matnr END || '], area vendite ' || {alias}.vkorg || '/' || {alias}.vtweg")


# ---------------------------------------------------------------------------
# Prezzi cliente / materiale (condizione ZPPC): ZPPC_BO.zip e ZPPC_FA.zip, articoli di Bologna e di
# Faenza, con il CSV dello stesso nome. Tabella condizioni 905 = conto cliente (Customer),
# 904 = destinatario merci (ShipToParty). Come ZSPT l'intestazione non ha la colonna ETag (i dati sì):
# da ConditionIsScale in poi i valori sono sotto la colonna successiva (data_col). Le condizioni a
# scaglioni hanno righe di scaglione (ConditionIsScale = X) con lo stesso ConditionRecord.
# Controlli CK554-CK557, export prd.export_prezzi_cliente_zip.
# ---------------------------------------------------------------------------
PPC_TABLES = ["ZPPC_BO", "ZPPC_FA"]
PPC_KEY_COLS = [DISC_TYPE, DISC_VKORG, DISC_VTWEG, DISC_SHIPTO, DISC_CUSTOMER, COND_MATERIAL]


def data_col(cur, table: str, name: str) -> str:
    """
    Colonna della tabella raw che contiene i dati del campo name del modello SAP. Se l'intestazione del
    file non ha ETag (presente nei dati dopo ConditionIsScale), i campi successivi a ConditionIsScale
    sono sotto la colonna seguente (l'ultimo sotto una colonna senza nome, "Unnamed: N").
    """
    cur.execute("""SELECT column_name FROM information_schema.columns
                   WHERE table_schema = 'raw' AND table_name = %s ORDER BY ordinal_position""", (table,))
    cols = [r[0] for r in cur.fetchall()]
    if "ETag" in cols or COND_IS_SCALE not in cols or name not in cols:
        return name
    i = cols.index(name)
    return cols[i + 1] if i > cols.index(COND_IS_SCALE) else name


def ppc_object_key(alias: str = "x") -> str:
    return " || '|' || ".join(f'COALESCE(TRIM({alias}."{c}"), \'\')' for c in PPC_KEY_COLS)


def ppc_tables(cur) -> list:
    return [t for t in PPC_TABLES if table_exists(cur, "raw", t)]


def ppc_rows_sql(cur, table: str) -> str:
    """
    Una riga per condizione ZPPC (righe di testata, non di scaglione), colonne normalizzate senza spazi:
    _source, object_key, ctype, vkorg, vtweg, shipto, customer, matnr, amount (prezzo della testata),
    scale_bad (prezzi degli scaglioni non numerici o negativi, separati da virgola; NULL se nessuno; quelli a
    zero li segnala CK558), scales (scaglioni "quantità = prezzo" in ordine di quantità; NULL se nessuno).
    """
    t = f"raw.{q(table)}"
    amount = data_col(cur, table, "ConditionRateValueText")
    scale = data_col(cur, table, COND_SCALE_VALUE)
    qty = data_col(cur, table, "ConditionScaleQuantity")
    num = "'^-?[0-9]+(\\.[0-9]+)?$'"
    return f"""
SELECT p."_source", {ppc_object_key("p")} AS object_key,
       COALESCE(TRIM(p."{DISC_TYPE}"), '') AS ctype,
       COALESCE(TRIM(p."{DISC_VKORG}"), '') AS vkorg,
       COALESCE(TRIM(p."{DISC_VTWEG}"), '') AS vtweg,
       COALESCE(TRIM(p."{DISC_SHIPTO}"), '') AS shipto,
       COALESCE(TRIM(p."{DISC_CUSTOMER}"), '') AS customer,
       COALESCE(TRIM(p."{COND_MATERIAL}"), '') AS matnr,
       COALESCE(TRIM(p."{amount}"), '') AS amount,
       sc.scale_bad, sc.scales
FROM {t} p
LEFT JOIN (SELECT s."_source", s."{COND_RECORD}" AS rec,
                  string_agg('[' || COALESCE(TRIM(s."{scale}"), '') || ']', ', ')
                      FILTER (WHERE CASE WHEN COALESCE(TRIM(s."{scale}"), '') ~ {num}
                                         THEN TRIM(s."{scale}")::numeric < 0 ELSE TRUE END) AS scale_bad,
                  string_agg(COALESCE(TRIM(s."{qty}"), '') || ' = ' || COALESCE(TRIM(s."{scale}"), ''), '; '
                             ORDER BY CASE WHEN TRIM(s."{qty}") ~ {num} THEN TRIM(s."{qty}")::numeric END,
                                      s."{qty}") AS scales
           FROM {t} s
           WHERE COALESCE(TRIM(s."{COND_IS_SCALE}"), '') = 'X'
           GROUP BY 1, 2) sc ON sc."_source" = p."_source" AND sc.rec = p."{COND_RECORD}"
WHERE COALESCE(TRIM(p."{COND_IS_SCALE}"), '') <> 'X'"""


def ppc_scale_rows_sql(cur, table: str) -> str:
    """
    Una riga per scaglione ZPPC (ConditionIsScale = X), colonne come ppc_rows_sql più qty e price dello
    scaglione; object_key = chiave della condizione | quantità dello scaglione (ppc_scale_key).
    """
    t = f"raw.{q(table)}"
    scale = data_col(cur, table, COND_SCALE_VALUE)
    qty = data_col(cur, table, "ConditionScaleQuantity")
    return f"""
SELECT s."_source", {ppc_object_key("s")} || '|' || COALESCE(TRIM(s."{qty}"), '') AS object_key,
       COALESCE(TRIM(s."{DISC_TYPE}"), '') AS ctype,
       COALESCE(TRIM(s."{DISC_VKORG}"), '') AS vkorg,
       COALESCE(TRIM(s."{DISC_VTWEG}"), '') AS vtweg,
       COALESCE(TRIM(s."{DISC_SHIPTO}"), '') AS shipto,
       COALESCE(TRIM(s."{DISC_CUSTOMER}"), '') AS customer,
       COALESCE(TRIM(s."{COND_MATERIAL}"), '') AS matnr,
       COALESCE(TRIM(s."{qty}"), '') AS qty,
       COALESCE(TRIM(s."{scale}"), '') AS price
FROM {t} s
WHERE COALESCE(TRIM(s."{COND_IS_SCALE}"), '') = 'X'"""


def ppc_check_sql(cur, select_from: str, scales: bool = False) -> str | None:
    """
    Query di un controllo su ZPPC, come cond_check_sql: x = condizioni (ppc_rows_sql) o, con scales,
    scaglioni (ppc_scale_rows_sql). None se nessun file.
    """
    rows_sql = ppc_scale_rows_sql if scales else ppc_rows_sql
    parts = [f"""
SELECT * FROM (
    WITH x AS ({rows_sql(cur, table)})
    {select_from.replace("{table}", table)}
) s""" for table in ppc_tables(cur)]
    return "\nUNION ALL".join(parts) if parts else None


def ppc_who(alias: str = "x") -> str:
    """Descrizione della condizione ZPPC nei messaggi: cliente o destinatario, materiale, area vendite."""
    return (f"CASE WHEN {alias}.customer <> '' THEN 'Cliente [' || {alias}.customer "
            f"ELSE 'Destinatario merci [' || {alias}.shipto END || '], materiale [' || {alias}.matnr "
            f"|| '], area vendite ' || {alias}.vkorg || '/' || {alias}.vtweg")


# ---------------------------------------------------------------------------
# Origine preferenziale dei prodotti (dichiarazioni dei fornitori): ORIGINE_MERCI_2026_2027_ENTRATE_2025.zip
# con il CSV dello stesso nome, per l'aggiornamento massivo degli info record acquisti già in SAP (EINA).
# Valgono solo le righe con ORIGINE_UE = YES (o SI), NO, DDT. Controlli CK568-CK572, export
# prd.export_origine_inforecord_xlsx. object_key = COD_FORN/CODMAT.
# ---------------------------------------------------------------------------
ORIGIN_TABLE = "ORIGINE_MERCI_2026_2027_ENTRATE_2025"
ORIGIN_REQUIRED = [("raw", ORIGIN_TABLE), ("ref", "SAP_EXPORT_EINA"), ("ref", "SAP_EXPORT_BUT000"),
                   ("ref", "SAP_EXPORT_T005S")]
ORIGIN_MONTHS = ("gen", "feb", "mar", "apr", "mag", "giu", "lug", "ago", "set", "ott", "nov", "dic")


CLI_SUPPLIER_TABLE = "S_SUPPL_GEN#AddDatiGenerali"   # fornitori 05a: in SAP sono il BP del cliente


def supplier_bp_sql(cur) -> str:
    """
    Codici fornitore del vecchio ERP e BP SAP (code, partner; una riga per BP): BU_SORT1 di BUT000 (gruppi ZBP
    e ZIC) o, per i fornitori 05a, REF_KUNNR tramite BU_SORT2. Stessa regola di get_lifnr_map degli info record.
    """
    groups = """TRIM(b."BU_GROUP") IN ('ZBP', 'ZIC')"""
    via_customer = ""
    if table_exists(cur, "raw", CLI_SUPPLIER_TABLE):
        via_customer = f"""
        UNION
        SELECT TRIM(a."LIFNR(k/*)"), TRIM(b."PARTNER")
        FROM raw.{q(CLI_SUPPLIER_TABLE)} a
        JOIN ref."SAP_EXPORT_BUT000" b ON TRIM(b."BU_SORT2") = TRIM(a."REF_KUNNR")
        WHERE {groups} AND COALESCE(TRIM(a."REF_KUNNR"), '') <> ''"""
    return f"""
        SELECT TRIM(b."BU_SORT1") AS code, TRIM(b."PARTNER") AS partner
        FROM ref."SAP_EXPORT_BUT000" b
        WHERE {groups} AND COALESCE(TRIM(b."BU_SORT1"), '') <> ''{via_customer}"""


def origin_rows_sql(cur) -> str:
    """
    Una riga per riga del file, colonne: rid (ctid in raw), _source, object_key, cod_forn, codmat, origine (YES, NO,
    DDT o il valore del file), paese, scadenza, verifica (valori del file senza spazi), valida (origine ammessa),
    bp (BP SAP del fornitore, NULL se assente), mat_ok (materiale in EINA), infnr e lifnr (info record
    di EINA non cancellato della coppia fornitore / materiale, NULL se assente), paese_ok (codice in SAP_EXPORT_T005S),
    data_ok (scadenza come data, NULL se vuota o non valida), n_dup (1 = riga da usare, >1 = altra
    riga dello stesso info record; precedenza YES, NO, DDT, poi ordine del file).
    BP del fornitore come negli info record: BU_SORT1 (gruppi ZBP e ZIC) o, per i fornitori 05a,
    REF_KUNNR tramite BU_SORT2. Con più BP vale quello che ha l'info record del materiale.
    """
    months = ", ".join(f"'{m}'" for m in ORIGIN_MONTHS)
    return f"""
WITH base AS (
        SELECT r.ctid AS rid, ROW_NUMBER() OVER (ORDER BY r.ctid) AS rn, r."_source",
               COALESCE(TRIM(r."COD_FORN"), '') AS cod_forn, COALESCE(TRIM(r."CODMAT"), '') AS codmat,
               CASE UPPER(COALESCE(TRIM(r."ORIGINE_UE"), '')) WHEN 'SI' THEN 'YES'
                    ELSE UPPER(COALESCE(TRIM(r."ORIGINE_UE"), '')) END AS origine,
               UPPER(COALESCE(TRIM(r."PAESE_DI_ORIGNE"), '')) AS paese,
               COALESCE(TRIM(r."SCADENZA_VALIDITA'"), '') AS scadenza,
               COALESCE(TRIM(r."VERIFICA_DDT"), '') AS verifica
        FROM raw.{q(ORIGIN_TABLE)} r),
     d AS (SELECT rid, m[1]::int AS gg, ARRAY_POSITION(ARRAY[{months}], LOWER(m[2])) AS mm,
                  CASE WHEN LENGTH(m[3]) = 2 THEN 2000 + m[3]::int ELSE m[3]::int END AS aa
           FROM (SELECT rid, REGEXP_MATCH(scadenza, '^([0-9]{{1,2}})-([A-Za-z]{{3}})-([0-9]{{2}}|20[0-9]{{2}})$') AS m
                 FROM base) s WHERE m IS NOT NULL),
     dt AS (SELECT rid, MAKE_DATE(aa, mm, 1) + (gg - 1) AS data_ok FROM d
            WHERE mm IS NOT NULL AND gg >= 1
              AND EXTRACT(MONTH FROM MAKE_DATE(aa, mm, 1) + (gg - 1)) = mm),
     sup AS (SELECT code, LTRIM(partner, '0') AS bp FROM ({supplier_bp_sql(cur)}) p),
     sup1 AS (SELECT code, MIN(bp) AS bp FROM sup GROUP BY 1),
     eina AS (SELECT TRIM("INFNR") AS infnr, TRIM("LIFNR") AS lifnr, TRIM("MATNR") AS matnr
              FROM ref."SAP_EXPORT_EINA"
              WHERE COALESCE(TRIM("LOEKZ"), '') = '' AND COALESCE(TRIM("MATNR"), '') <> ''),
     mat AS (SELECT DISTINCT matnr FROM eina),
     pair AS (SELECT DISTINCT ON (b.rid) b.rid, e.infnr, e.lifnr
              FROM base b JOIN sup ON sup.code = b.cod_forn
              JOIN eina e ON e.matnr = b.codmat AND LTRIM(e.lifnr, '0') = sup.bp
              ORDER BY b.rid, e.infnr),
     land AS (SELECT DISTINCT TRIM("LAND1") AS land1 FROM ref."SAP_EXPORT_T005S"),
     x AS (SELECT b.*, b.cod_forn || '/' || b.codmat AS object_key, b.origine IN ('YES', 'NO', 'DDT') AS valida,
                  sup1.bp, mat.matnr IS NOT NULL AS mat_ok, pair.infnr, pair.lifnr,
                  land.land1 IS NOT NULL AS paese_ok, dt.data_ok
           FROM base b
           LEFT JOIN sup1 ON sup1.code = b.cod_forn
           LEFT JOIN mat ON mat.matnr = b.codmat
           LEFT JOIN pair ON pair.rid = b.rid
           LEFT JOIN land ON land.land1 = b.paese
           LEFT JOIN dt ON dt.rid = b.rid)
SELECT x.*, CASE WHEN valida AND infnr IS NOT NULL
                 THEN ROW_NUMBER() OVER (PARTITION BY valida, infnr
                                         ORDER BY ARRAY_POSITION(ARRAY['YES', 'NO', 'DDT'], origine), rn)
                 ELSE 1 END AS n_dup
FROM x"""


def origin_check_sql(cur, message: str, ok_message: str = "NULL", where: str = "TRUE") -> str:
    """Query di un controllo sull'origine: message e ok_message sono espressioni SQL sulle colonne di
    origin_rows_sql (alias x), solo righe con origine ammessa."""
    return f"""
SELECT '{ORIGIN_TABLE}', x.object_key, {message}, x."_source", {ok_message}
FROM ({origin_rows_sql(cur)}) x
WHERE x.valida AND ({where})"""


# ---------------------------------------------------------------------------
# Giacenze fisiche per ubicazione (DM22_STOCK-FISICO.zip): un CSV per plant. Controlli CK573-CK575 e CK580,
# export prd.export_stock_fisico_zip. object_key = MATNR/LGPLA/BATCH. I campi dell'ERP sono riempiti
# con spazi fino a lunghezza fissa: i confronti sono senza spazi.
# ---------------------------------------------------------------------------
# Tabella raw -> (numero magazzino EWM LGNUM, divisione WERKS): Sala Bolognese e Faenza
STOCK_TABLES = {"UBICAZIONI-B": ("SB01", "IT11"), "UBICAZIONI-F": ("FA01", "IT12")}
# Controllo -> tabella ref necessaria
STOCK_CHECKS = {"CK573": "SAP_EXPORT_LAGP", "CK574": "SAP_EXPORT_MARC", "CK575": "SAP_EXPORT_MARC",
                "CK580": "SAP_EXPORT_MARC"}


def stock_tables(cur) -> list:
    return [t for t in STOCK_TABLES if table_exists(cur, "raw", t)]


def stock_rows_sql(cur, table: str) -> str:
    """
    Una riga per riga del file, colonne: rid (ctid in raw), _source, object_key, e per ogni controllo di
    STOCK_CHECKS il messaggio di errore (ck573, ck574, ck575, ck580; NULL = Ok o tabella ref non caricata).
    CK574 non segnala i materiali assenti in MARC, già in CK580.
    """
    lgnum, werks = STOCK_TABLES[table]
    lagp = table_exists(cur, "ref", "SAP_EXPORT_LAGP")
    marc = table_exists(cur, "ref", "SAP_EXPORT_MARC")
    lagp_sql = (f"""SELECT DISTINCT TRIM("LGPLA") AS lgpla FROM ref."SAP_EXPORT_LAGP"
                    WHERE TRIM("LGNUM") = '{lgnum}'""" if lagp else "SELECT NULL::text AS lgpla WHERE FALSE")
    marc_sql = (f"""SELECT TRIM("MATNR") AS matnr, BOOL_OR(TRIM("XCHPF") = 'X') AS a_partita
                    FROM ref."SAP_EXPORT_MARC" WHERE TRIM("WERKS") = '{werks}' GROUP BY 1""" if marc
                else "SELECT NULL::text AS matnr, FALSE AS a_partita WHERE FALSE")
    return f"""
SELECT * FROM (
    WITH lagp AS ({lagp_sql}),
         marc AS ({marc_sql}),
         b AS (SELECT r.ctid AS rid, r."_source", COALESCE(TRIM(r."MATNR"), '') AS matnr,
                      COALESCE(TRIM(r."LGPLA"), '') AS lgpla, COALESCE(TRIM(r."BATCH"), '') AS batch
               FROM raw.{q(table)} r)
    SELECT b.rid, b."_source", b.matnr || '/' || b.lgpla || '/' || b.batch AS object_key,
           CASE WHEN {lagp} AND lagp.lgpla IS NULL
                THEN 'Ubicazione [' || b.lgpla || '] non presente in SAP nel magazzino {lgnum} (SAP_EXPORT_LAGP)'
           END AS ck573,
           CASE WHEN b.batch <> '' AND marc.matnr IS NOT NULL AND NOT COALESCE(marc.a_partita, FALSE)
                THEN 'Partita [' || b.batch || '] indicata, ma il materiale [' || b.matnr
                     || '] non è gestito a partita nella divisione {werks} (SAP_EXPORT_MARC.XCHPF)'
           END AS ck574,
           CASE WHEN b.batch = '' AND marc.a_partita
                THEN 'Partita vuota, ma il materiale [' || b.matnr
                     || '] è gestito a partita nella divisione {werks} (SAP_EXPORT_MARC.XCHPF)'
           END AS ck575,
           CASE WHEN {marc} AND marc.matnr IS NULL
                THEN 'Materiale [' || b.matnr || '] divisione [{werks}] non presente in SAP (SAP_EXPORT_MARC)'
           END AS ck580
    FROM b
    LEFT JOIN lagp ON lagp.lgpla = b.lgpla
    LEFT JOIN marc ON marc.matnr = b.matnr
) s"""


def stock_check_sql(cur, check_id: str) -> str | None:
    """Query di un controllo di STOCK_CHECKS su tutte le STOCK_TABLES caricate; None se nessuna."""
    return "\nUNION ALL".join(f"""
SELECT '{t}', x.object_key, x.{check_id.lower()}, x."_source" FROM ({stock_rows_sql(cur, t)}) x"""
                              for t in stock_tables(cur)) or None


# ---------------------------------------------------------------------------
# Giacenze logiche (DM23-STOCK-LOGICO.zip): testate S_MARA e posizioni S_MARD dei documenti di ripresa dati.
# I CSV hanno gli stessi nomi di quelli dei materiali (DM03A): in raw hanno il suffisso #LOGICO
# (ingest_zip_to_raw.ZIP_TABLE_SUFFIX). Controlli CK576-CK579, export prd.export_stock_logico_zip.
# object_key = MBLNR/POSNR.
# ---------------------------------------------------------------------------
LOGIC_HEADER, LOGIC_ITEM = "S_MARA#LOGICO", "S_MARD#LOGICO"
# Controllo -> tabella ref necessaria
LOGIC_CHECKS = {"CK576": "SAP_EXPORT_MARC", "CK577": "SAP_EXPORT_MARC", "CK578": "SAP_EXPORT_BUT000",
                "CK579": "SAP_EXPORT_MARC"}


def logic_rows_sql(cur) -> str:
    """
    Una riga per posizione, colonne: rid (ctid in raw), _source, object_key, mblnr, bp (BP SAP del fornitore, NULL
    se vuoto, assente o ambiguo) e per ogni controllo di LOGIC_CHECKS il messaggio di errore (ck576 ... ck579;
    NULL = Ok o tabella ref non caricata). CK577 non segnala i materiali assenti in MARC, già in CK576.
    """
    marc = table_exists(cur, "ref", "SAP_EXPORT_MARC")
    but000 = table_exists(cur, "ref", "SAP_EXPORT_BUT000")
    marc_sql = ("""SELECT TRIM("MATNR") AS matnr, TRIM("WERKS") AS werks, BOOL_OR(TRIM("XCHPF") = 'X') AS a_partita
                   FROM ref."SAP_EXPORT_MARC" GROUP BY 1, 2""" if marc
                else "SELECT NULL::text AS matnr, NULL::text AS werks, FALSE AS a_partita WHERE FALSE")
    sup_sql = (f"SELECT code, MIN(partner) AS bp, COUNT(DISTINCT partner) AS n FROM ({supplier_bp_sql(cur)}) p GROUP BY 1"
               if but000 else "SELECT NULL::text AS code, NULL::text AS bp, 0 AS n WHERE FALSE")
    return f"""
SELECT * FROM (
    WITH marc AS ({marc_sql}),
         sup AS ({sup_sql}),
         b AS (SELECT r.ctid AS rid, r."_source", COALESCE(TRIM(r."MBLNR(k/*)"), '') AS mblnr,
                      COALESCE(TRIM(r."POSNR(k/*)"), '') AS posnr, COALESCE(TRIM(r."MATNR(*)"), '') AS matnr,
                      COALESCE(TRIM(r."WERKS(*)"), '') AS werks, COALESCE(TRIM(r."CHARG"), '') AS charg,
                      COALESCE(TRIM(r."LIFNR"), '') AS lifnr
               FROM raw.{q(LOGIC_ITEM)} r)
    SELECT b.rid, b."_source", b.mblnr || '/' || b.posnr AS object_key, b.mblnr,
           CASE WHEN sup.n = 1 THEN sup.bp END AS bp,
           CASE WHEN {marc} AND marc.matnr IS NULL
                THEN 'Materiale [' || b.matnr || '] divisione [' || b.werks || '] non presente in SAP (SAP_EXPORT_MARC)'
           END AS ck576,
           CASE WHEN b.charg <> '' AND marc.matnr IS NOT NULL AND NOT COALESCE(marc.a_partita, FALSE)
                THEN 'Partita [' || b.charg || '] indicata, ma il materiale [' || b.matnr
                     || '] non è gestito a partita nella divisione [' || b.werks || '] (SAP_EXPORT_MARC.XCHPF)'
           END AS ck577,
           CASE WHEN NOT {but000} OR b.lifnr = '' THEN NULL
                WHEN sup.code IS NULL THEN 'Fornitore [' || b.lifnr
                     || '] senza codice SAP (BP ZBP o ZIC) in SAP_EXPORT_BUT000'
                WHEN sup.n > 1 THEN 'Fornitore [' || b.lifnr || '] associato a ' || sup.n
                     || ' BP SAP in SAP_EXPORT_BUT000'
           END AS ck578,
           CASE WHEN b.charg = '' AND marc.a_partita
                THEN 'Partita vuota, ma il materiale [' || b.matnr
                     || '] è gestito a partita nella divisione [' || b.werks || '] (SAP_EXPORT_MARC.XCHPF)'
           END AS ck579
    FROM b
    LEFT JOIN marc ON marc.matnr = b.matnr AND marc.werks = b.werks
    LEFT JOIN sup ON sup.code = b.lifnr
) s"""


def logic_check_sql(cur, check_id: str) -> str:
    """Query di un controllo di LOGIC_CHECKS; per CK578 solo le posizioni con un fornitore."""
    ok = "'Fornitore trascodificato nel BP SAP ' || x.bp" if check_id == "CK578" else "NULL"
    where = f"WHERE x.bp IS NOT NULL OR x.{check_id.lower()} IS NOT NULL" if check_id == "CK578" else ""
    return f"""
SELECT '{LOGIC_ITEM}', x.object_key, x.{check_id.lower()}, x."_source", {ok}
FROM ({logic_rows_sql(cur)}) x {where}"""


# ---------------------------------------------------------------------------
# Descrizioni dei materiali in altre lingue (stg.S_MAKT_STG, file S_MAKT_STG.xlsx in in_source_others,
# ricaricato a ogni run): integrano S_MAKT dei materiali (DM03A) in prd.export_materiali_zip, solo per le
# coppie materiale + lingua che l'ERP non ha. Controllo CK581 (descrizione oltre MAKT_MAX_LEN caratteri)
# sulle descrizioni dell'ERP e su quelle aggiunte. object_key = MATNR/SPRAS. Confronti senza spazi.
# ---------------------------------------------------------------------------
MAKT_STG = "S_MAKT_STG"
MAKT_MAX_LEN = 40          # lunghezza massima di MAKTX in SAP
# Ruolo -> prefissi della colonna (le intestazioni hanno i marcatori (k/*) e (*))
MAKT_ROLES = {"matnr": ("PRODUCT", "MATNR"), "spras": ("SPRAS",), "maktx": ("MAKTX",)}


def makt_columns(cur, schema: str, table: str) -> dict | None:
    """{ruolo: nome della colonna} di una tabella delle descrizioni; None se la tabella o una colonna manca."""
    cur.execute("""SELECT column_name FROM information_schema.columns
                   WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position""", (schema, table))
    cols = [r[0] for r in cur.fetchall()]
    found = {role: next((c for c in cols if c.upper().startswith(prefixes)), None)
             for role, prefixes in MAKT_ROLES.items()}
    return found if cols and all(found.values()) else None


def makt_stg_rows_sql(cur) -> str | None:
    """
    Una riga per riga di stg.S_MAKT_STG, colonne: rid (ctid), _source (file DM03A del materiale in raw.S_MARA,
    NULL se assente), matnr, spras, maktx (senza spazi), scarto (motivo per cui la riga non può essere usata,
    NULL = utilizzabile), in_erp (lingua già presente in raw.S_MAKT: la riga è ignorata), ck581 (messaggio
    di CK581, solo per le righe utilizzabili e non in ERP). None se la tabella STG o raw.S_MARA mancano.
    """
    stg = makt_columns(cur, "stg", MAKT_STG)
    if not stg or not table_exists(cur, "raw", "S_MARA"):
        return None
    erp = makt_columns(cur, "raw", "S_MAKT")
    erp_sql = (f"""SELECT DISTINCT TRIM({q(erp["matnr"])}) AS matnr, TRIM({q(erp["spras"])}) AS spras
                   FROM raw."S_MAKT" """ if erp else "SELECT NULL::text AS matnr, NULL::text AS spras WHERE FALSE")
    return f"""
SELECT * FROM (
    WITH mara AS (SELECT TRIM("PRODUCT(k/*)") AS matnr, MIN("_source") AS src FROM raw."S_MARA" GROUP BY 1),
         erp AS ({erp_sql}),
         b AS (SELECT s.ctid AS rid, COALESCE(TRIM(s.{q(stg["matnr"])}), '') AS matnr,
                      COALESCE(TRIM(s.{q(stg["spras"])}), '') AS spras,
                      COALESCE(TRIM(s.{q(stg["maktx"])}), '') AS maktx,
                      ROW_NUMBER() OVER (PARTITION BY TRIM(s.{q(stg["matnr"])}), TRIM(s.{q(stg["spras"])})
                                         ORDER BY s.ctid) AS n
               FROM stg.{q(MAKT_STG)} s),
         c AS (SELECT b.*, mara.src,
                      CASE WHEN b.matnr = '' THEN 'Codice materiale vuoto'
                           WHEN b.spras !~ '^[A-Za-z0-9]{{1,2}}$' THEN 'Lingua non valida (codice di 1 o 2 caratteri)'
                           WHEN b.maktx = '' THEN 'Descrizione vuota'
                           WHEN mara.matnr IS NULL
                               THEN 'Materiale non presente nei materiali dell''ERP (S_MARA di DM03A)'
                           WHEN b.n > 1 THEN 'Riga ripetuta per materiale e lingua: vale la prima'
                      END AS scarto,
                      erp.matnr IS NOT NULL AS in_erp
               FROM b LEFT JOIN mara ON mara.matnr = b.matnr
               LEFT JOIN erp ON erp.matnr = b.matnr AND erp.spras = b.spras)
    SELECT rid, src AS "_source", matnr, spras, maktx, scarto, in_erp,
           CASE WHEN scarto IS NULL AND NOT in_erp AND LENGTH(maktx) > {MAKT_MAX_LEN}
                THEN 'Descrizione di ' || LENGTH(maktx) || ' caratteri: in SAP al massimo {MAKT_MAX_LEN} (MAKTX)'
           END AS ck581
    FROM c
) s"""


def makt_check_sql(cur) -> str | None:
    """CK581 sulle descrizioni dell'ERP (raw.S_MAKT) e su quelle aggiunte da S_MAKT_STG; None se nessuna tabella."""
    parts = []
    erp = makt_columns(cur, "raw", "S_MAKT")
    if erp:
        m, s, d = (q(erp[r]) for r in ("matnr", "spras", "maktx"))
        parts.append(f"""
SELECT 'S_MAKT', TRIM({m}) || '/' || TRIM({s}),
       CASE WHEN LENGTH(TRIM({d})) > {MAKT_MAX_LEN}
            THEN 'Descrizione di ' || LENGTH(TRIM({d})) || ' caratteri: in SAP al massimo {MAKT_MAX_LEN} (MAKTX)' END,
       "_source"
FROM raw."S_MAKT" """)
    stg = makt_stg_rows_sql(cur)
    if stg:
        parts.append(f"""
SELECT '{MAKT_STG}', x.matnr || '/' || x.spras, x.ck581, x."_source"
FROM ({stg}) x WHERE x.scarto IS NULL AND NOT x.in_erp""")
    return "\nUNION ALL".join(parts) or None


# ---------------------------------------------------------------------------
# Ordini di vendita (DM25_SD-OrdVen): committente (AG) il cui BP SAP (BU_SORT2 di BUT000) è del gruppo ZDM, cioè un
# destinatario merci. Il cliente vero è il KUNNR di SAP_EXPORT_KNVP che ha quel BP come destinatario merci (PARVW WE,
# KUNN2 = BP) nell'area vendite dell'ordine: sostituisce KUNNR in AG, RG e RE (SO_ZDM_ROLES) nel file per SAP
# (prd.export_ordini_vendita_zip). Controllo CK583 (nessun cliente o più di uno; esclude l'ordine intero).
# ---------------------------------------------------------------------------
SO_ZDM_GROUP = "ZDM"
SO_ZDM_ROLES = ("AG", "RG", "RE")


def so_zdm_rows_sql(cur) -> str | None:
    """
    Una riga per ordine con committente ZDM, colonne: vbeln, kunnr (codice AG del file), bp (BP ZDM), cliente (BP del
    cliente, NULL se non trovato o non univoco), n (clienti trovati), area (VKORG/VTWEG/SPART), _source.
    None se raw.S_VBPA o ref.SAP_EXPORT_BUT000 mancano; senza SAP_EXPORT_KNVP nessun cliente è trovato.
    """
    if not (table_exists(cur, "raw", "S_VBPA") and table_exists(cur, "ref", "SAP_EXPORT_BUT000")):
        return None
    area = ("""COALESCE(TRIM(k."VKORG(*)"), '') AS vkorg, COALESCE(TRIM(k."VTWEG(*)"), '') AS vtweg,
                 COALESCE(TRIM(k."SPART(*)"), '') AS spart"""
            if table_exists(cur, "raw", "S_VBAK") else "'' AS vkorg, '' AS vtweg, '' AS spart")
    join_vbak = ("""LEFT JOIN raw."S_VBAK" k ON TRIM(k."VBELN(k/*)") = TRIM(p."VBELN(k/*)")"""
                 if table_exists(cur, "raw", "S_VBAK") else "")
    knvp = ("""SELECT TRIM("KUNN2") AS kunn2, TRIM("VKORG") AS vkorg, TRIM("VTWEG") AS vtweg, TRIM("SPART") AS spart,
                      COUNT(DISTINCT TRIM("KUNNR")) AS n, MIN(TRIM("KUNNR")) AS cliente
               FROM ref."SAP_EXPORT_KNVP"
               WHERE TRIM("PARVW") = 'WE' AND TRIM("KUNNR") <> TRIM("KUNN2") GROUP BY 1, 2, 3, 4"""
            if table_exists(cur, "ref", "SAP_EXPORT_KNVP") else
            "SELECT NULL::text AS kunn2, NULL AS vkorg, NULL AS vtweg, NULL AS spart, 0 AS n, NULL::text AS cliente WHERE FALSE")
    return f"""
SELECT * FROM (
    WITH but AS (SELECT TRIM("BU_SORT2") AS code, COUNT(DISTINCT TRIM("PARTNER")) AS n, MIN(TRIM("PARTNER")) AS bp
                 FROM ref."SAP_EXPORT_BUT000" WHERE COALESCE(TRIM("BU_SORT2"), '') <> '' GROUP BY 1),
         grp AS (SELECT TRIM("PARTNER") AS bp, MIN(TRIM("BU_GROUP")) AS g FROM ref."SAP_EXPORT_BUT000" GROUP BY 1),
         ag AS (SELECT DISTINCT ON (TRIM(p."VBELN(k/*)")) TRIM(p."VBELN(k/*)") AS vbeln,
                       COALESCE(TRIM(p."KUNNR(k/*)"), '') AS kunnr, p."_source", {area}
                FROM raw."S_VBPA" p {join_vbak}
                WHERE TRIM(p."PARVW(k/*)") = 'AG' ORDER BY TRIM(p."VBELN(k/*)"), p.ctid),
         knvp AS ({knvp})
    SELECT ag.vbeln, ag.kunnr, but.bp, CASE WHEN knvp.n = 1 THEN knvp.cliente END AS cliente, COALESCE(knvp.n, 0) AS n,
           ag.vkorg || '/' || ag.vtweg || '/' || ag.spart AS area, ag."_source"
    FROM ag
    JOIN but ON but.code = ag.kunnr AND but.n = 1
    JOIN grp ON grp.bp = but.bp AND grp.g = '{SO_ZDM_GROUP}'
    LEFT JOIN knvp ON knvp.kunn2 = but.bp AND knvp.vkorg = ag.vkorg AND knvp.vtweg = ag.vtweg AND knvp.spart = ag.spart
) s"""


def so_zdm_check_sql(cur) -> str | None:
    """CK583: un esito per ordine con committente ZDM; object_key = VBELN/AG/KUNNR (come CK561)."""
    rows = so_zdm_rows_sql(cur)
    if not rows:
        return None
    knvp = table_exists(cur, "ref", "SAP_EXPORT_KNVP")
    missing = ("'nessun cliente in SAP_EXPORT_KNVP con il BP come destinatario merci (WE) nell''area vendite '"
               if knvp else "'SAP_EXPORT_KNVP non caricata: cliente collegato non ricavabile (area vendite '")
    close = "" if knvp else " || ')'"
    return f"""
SELECT 'S_VBPA', x.vbeln || '/AG/' || x.kunnr,
       CASE WHEN x.cliente IS NULL
            THEN 'Committente (AG) [' || x.kunnr || '] con BP [' || x.bp || '] del gruppo {SO_ZDM_GROUP}: '
                 || CASE WHEN x.n > 1 THEN x.n || ' clienti in SAP_EXPORT_KNVP con il BP come destinatario merci (WE) '
                                          || 'nell''area vendite ' || x.area
                         ELSE {missing} || x.area{close} END
       END,
       x."_source",
       'Committente [' || x.kunnr || '] con BP [' || x.bp || '] del gruppo {SO_ZDM_GROUP}: in {", ".join(SO_ZDM_ROLES)} il cliente '
       || COALESCE(x.cliente, '') || ' (SAP_EXPORT_KNVP)'
FROM ({rows}) x"""
