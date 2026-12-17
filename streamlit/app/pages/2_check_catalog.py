"""
MDG — Migration Data Governance
POSIZIONE: mdg-v0/streamlit/app/pages/2_check_catalog.py

Check Catalog — visualizza e gestisce i controlli attivi della pipeline
"""

import os
import json
from datetime import datetime
import streamlit as st
import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor
from mdg_auth import require_login, render_sidebar_menu
from mdg_env_ui import require_env, env_db_name, check_states_path

st.set_page_config(
    page_title="Check Catalog",
    page_icon="📋",
    layout="wide",
)

require_login()
render_sidebar_menu()
require_env()   # ambiente SAP obbligatorio: senza, la pagina si ferma con un avviso

STATES_PATH = check_states_path()   # stato dei controlli dell'ambiente scelto

# Categorie dei controlli (stg.check_catalog.category), nell'ordine di visualizzazione.
# Le categorie presenti nel DB ma non elencate qui vengono accodate col proprio codice.
CATEGORY_LABELS = {
    "BP":      "Business Partner (Fornitori, Clienti, Dest. merci)",
    "MAT":     "Materiali",
    "CLF":     "Classificazione materiali",
    "BOM":     "Distinte base",
    "ROUTING": "Cicli di lavorazione",
    "PIR":     "Inforecord acquisti",
    "CMIR":    "Inforecord vendite",
    "PRICE":   "Condizioni di vendita",
    "PO":      "Ordini di acquisto",
    "SO":      "Ordini di vendita",
    "CONTR":   "Contratti di acquisto",
    "STK":     "Giacenze",
}

# ---------------------------------------------------------------------------
# Funzioni DB
# ---------------------------------------------------------------------------

def get_db_params():
    return {
        "host":     os.environ["POSTGRES_HOST"],
        "port":     os.environ["POSTGRES_PORT"],
        "dbname":   env_db_name(),           # database dell'ambiente SAP scelto
        "user":     os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }

def run_query(sql: str, params=None) -> pd.DataFrame:
    conn = psycopg2.connect(**get_db_params(), cursor_factory=RealDictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return pd.DataFrame(rows)
    finally:
        conn.close()

def save_states(check_ids: list[str], new_state: bool):
    """Aggiorna DB e JSON in modo sincrono per uno o più check."""
    conn = psycopg2.connect(**get_db_params())
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE stg.check_catalog
                SET is_active = %s, updated_at = NOW()
                WHERE check_id = ANY(%s)
            """, (new_state, list(check_ids)))
        conn.commit()
    finally:
        conn.close()
    try:
        if os.path.exists(STATES_PATH):
            with open(STATES_PATH, "r") as f:
                states = json.load(f)
        else:
            states = {}
        for check_id in check_ids:
            states[check_id] = new_state
        with open(STATES_PATH, "w") as f:
            json.dump(states, f, indent=2)
    except Exception as e:
        st.warning(f"DB aggiornato ma impossibile scrivere {STATES_PATH}: {e}")

def save_state(check_id: str, new_state: bool):
    save_states([check_id], new_state)

def save_exclude(check_id: str, exclude: bool):
    """
    Flag "esclusione dall'output" di un check: DB e JSON (sezione exclude_output, riletta
    a ogni run da setup.apply_check_states). Solo per i check che la supportano.
    """
    conn = psycopg2.connect(**get_db_params())
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE stg.check_catalog SET exclude_output = %s, updated_at = NOW()
                WHERE check_id = %s AND exclude_supported
            """, (exclude, check_id))
        conn.commit()
    finally:
        conn.close()
    try:
        states = {}
        if os.path.exists(STATES_PATH):
            with open(STATES_PATH, "r") as f:
                states = json.load(f)
        states.setdefault("exclude_output", {})[check_id] = exclude
        with open(STATES_PATH, "w") as f:
            json.dump(states, f, indent=2)
    except Exception as e:
        st.warning(f"DB aggiornato ma impossibile scrivere {STATES_PATH}: {e}")

@st.dialog("Conferma modifica massiva")
def confirm_bulk_dialog(check_ids: list[str], new_state: bool, scope_label: str):
    azione = "attivare" if new_state else "disattivare"
    st.write(f"Vuoi {azione} **{len(check_ids)}** controlli ({scope_label})?")
    col_ok, col_cancel = st.columns(2)
    if col_ok.button("✅ Conferma", type="primary", width="stretch"):
        save_states(check_ids, new_state)
        # Il browser conserva il valore dei toggle finché la loro key non cambia:
        # cambiando versione i toggle vengono ricreati con lo stato letto dal DB
        # (altrimenti mostrerebbero, e risalverebbero, lo stato precedente).
        st.session_state["catalog_toggle_ver"] = st.session_state.get("catalog_toggle_ver", 0) + 1
        esito = "attivati ✅" if new_state else "disattivati ⏸️"
        st.session_state["catalog_bulk_msg"] = f"{len(check_ids)} controlli {esito}"
        st.rerun()
    if col_cancel.button("Annulla", width="stretch"):
        st.rerun()

def export_catalog() -> list:
    """Esporta tutti i record di stg.check_catalog come lista di dict."""
    conn = psycopg2.connect(**get_db_params(), cursor_factory=RealDictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT check_id, check_desc, category, check_type, severity,
                       target_table, target_field, ref_table, is_active
                FROM stg.check_catalog
                ORDER BY check_type, check_id
            """)
            rows = cur.fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()

def get_check_types() -> list[str]:
    """
    Legge i tipi di controllo distinti da stg.check_catalog.
    Restituisce la lista nell'ordine logico predefinito; i tipi non mappati
    vengono accodati in ordine alfabetico.
    """
    LOGICAL_ORDER = ["SAP_REF", "EXISTENCE", "CROSS_TABLE", "EXT_REF"]
    conn = psycopg2.connect(**get_db_params(), cursor_factory=RealDictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DISTINCT check_type
                FROM stg.check_catalog
                WHERE check_type IS NOT NULL
                ORDER BY check_type
            """)
            db_types = [r["check_type"] for r in cur.fetchall()]
    finally:
        conn.close()
    known   = [t for t in LOGICAL_ORDER if t in db_types]
    unknown = sorted(t for t in db_types if t not in LOGICAL_ORDER)
    return known + unknown

def get_category_counts() -> dict[str, int]:
    """
    Numero di check per categoria: tutte le categorie di CATEGORY_LABELS
    (anche a zero) più quelle presenti solo nel DB, in coda in ordine alfabetico.
    """
    df_cat = run_query("""
        SELECT category, COUNT(*) AS n
        FROM stg.check_catalog
        GROUP BY category
    """)
    db_counts = dict(zip(df_cat["category"], df_cat["n"])) if not df_cat.empty else {}
    counts = {c: int(db_counts.get(c, 0)) for c in CATEGORY_LABELS}
    for c in sorted(set(db_counts) - set(CATEGORY_LABELS)):
        counts[c] = int(db_counts[c])
    return counts


def upsert_catalog(records: list) -> tuple[int, int]:
    conn = psycopg2.connect(**get_db_params())
    inserted = updated = 0
    try:
        with conn.cursor() as cur:
            for r in records:
                cur.execute("""
                    INSERT INTO stg.check_catalog
                        (check_id, check_desc, category, check_type, severity,
                         target_table, target_field, ref_table, is_active, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (check_id) DO UPDATE SET
                        check_desc   = EXCLUDED.check_desc,
                        category     = EXCLUDED.category,
                        check_type   = EXCLUDED.check_type,
                        severity     = EXCLUDED.severity,
                        target_table = EXCLUDED.target_table,
                        target_field = EXCLUDED.target_field,
                        ref_table    = EXCLUDED.ref_table,
                        is_active    = EXCLUDED.is_active,
                        updated_at   = NOW()
                    RETURNING (xmax = 0) AS is_insert
                """, (
                    r["check_id"], r["check_desc"], r.get("category", "BP"),
                    r["check_type"], r["severity"],
                    r["target_table"], r["target_field"], r.get("ref_table"),
                    r.get("is_active", True),
                ))
                row = cur.fetchone()
                if row and row[0]:
                    inserted += 1
                else:
                    updated += 1
        conn.commit()
    finally:
        conn.close()
    return inserted, updated

# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------
st.markdown(
    '<h1 style="color:#38BDF8;">📋 MDG — Check Catalog </h1>',
    unsafe_allow_html=True,
)
st.caption(":yellow[Elenco dei controlli di qualità configurati nella pipeline MDG.]")
st.divider()

# ---------------------------------------------------------------------------
# Tab
# ---------------------------------------------------------------------------
tab_controllo, tab_backup = st.tabs(["📋 Controllo", "💾 Import / Export"])

# ===========================================================================
# TAB 1 — Controllo
# ===========================================================================
# Le uscite anticipate usano return (non st.stop()) per non bloccare il tab Import / Export.
# Filtri per stato del controllo: nome -> maschera sul DataFrame del catalogo
STATE_FILTERS = {
    "Attivi":   lambda d: d["is_active"].astype(bool),
    "Inattivi": lambda d: ~d["is_active"].astype(bool),
    "Escludono dall'output": lambda d: d["is_active"].astype(bool) & d["exclude_output"].astype(bool),
}


def render_tab_controllo():

    # Verifica anticipata che la tabella esista — evita crash sulla riga dei filtri
    try:
        check_types_db  = get_check_types()
        category_counts = get_category_counts()
    except Exception:
        st.info("⚠️ Nessun dato disponibile. Avvia la pipeline Bruin per inizializzare il database.")
        return

    if sum(category_counts.values()) == 0:
        st.info(
            "⚠️ Il catalogo dei controlli è vuoto. Avvia la pipeline Bruin "
            "oppure importa un backup dal tab **💾 Import / Export**."
        )
        return

    # Filtro per categoria
    col_cat, col_state, _ = st.columns([3, 3, 2])
    with col_cat:
        category_filter = st.selectbox(
            "Categoria",
            options=["Tutte"] + list(category_counts),
            format_func=lambda c: (
                f"Tutte ({sum(category_counts.values())})" if c == "Tutte"
                else f"{CATEGORY_LABELS.get(c, c)} ({category_counts[c]})"
            ),
            key="catalog_category_filter",
        )
    with col_state:
        # Un controllo è mostrato se rientra in almeno uno degli stati scelti
        state_filter = st.multiselect(
            "Stato",
            options=list(STATE_FILTERS),
            default=["Attivi", "Inattivi"],
            key="catalog_state_filter",
            help="Attivi / Inattivi: stato del controllo. Escludono dall'output: controlli attivi "
                 "con il flag \"Escludi dall'output\" attivo.",
        )

    where_clause = "1=1"
    params = None
    if category_filter != "Tutte":
        where_clause = "category = %s"
        params = (category_filter,)

    try:
        df = run_query(f"""
            SELECT check_id, check_desc, category, check_type, severity,
                   target_table, target_field, ref_table, is_active,
                   exclude_supported, exclude_output, updated_at
            FROM stg.check_catalog
            WHERE {where_clause}
            ORDER BY check_type, check_id
        """, params)
    except Exception as e:
        st.error(f"Errore lettura catalogo: {e}")
        return

    if df.empty:
        st.info("Nessun controllo configurato per questa categoria.")
        return

    # KPI
    total    = len(df)
    attivi   = int(df["is_active"].sum())
    inattivi = total - attivi
    esclusi  = int((df["is_active"].astype(bool) & df["exclude_output"].astype(bool)).sum())
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Check totali", total)
    c2.metric("✅ Attivi",    attivi)
    c3.metric("⏸️ Inattivi",  inattivi)
    c4.metric("🚫 Escludono dall'output", esclusi,
              help="Check attivi con l'esclusione dall'output attiva: i record in errore "
                   "non vengono scritti nei file per SAP (finiscono in out_source_mdg/discarded).")

    # Filtro per stato: riduce le card e il perimetro di "Attiva/Disattiva tutti"
    if state_filter:
        mask = pd.Series(False, index=df.index)
        for state in state_filter:
            mask |= STATE_FILTERS[state](df)
        df = df[mask]
    else:
        df = df.iloc[0:0]
    if df.empty:
        st.info("Nessun controllo negli stati selezionati.")
        return

    # Attivazione / disattivazione massiva dei check visualizzati (categoria e stato filtrati)
    if "catalog_bulk_msg" in st.session_state:
        st.toast(st.session_state.pop("catalog_bulk_msg"), icon="💾")
    scope_label = (
        "tutte le categorie" if category_filter == "Tutte"
        else CATEGORY_LABELS.get(category_filter, category_filter)
    )
    if set(state_filter) != {"Attivi", "Inattivi"}:
        scope_label += " — stato: " + ", ".join(state_filter)
    ids_inattivi = df.loc[~df["is_active"].astype(bool), "check_id"].tolist()
    ids_attivi   = df.loc[df["is_active"].astype(bool), "check_id"].tolist()
    col_on, col_off, _ = st.columns([2, 2, 4])
    if col_on.button(
        f"✅ Attiva tutti ({len(ids_inattivi)})",
        disabled=not ids_inattivi,
        width="stretch",
        help=f"Attiva tutti i controlli visualizzati: {scope_label}",
    ):
        confirm_bulk_dialog(ids_inattivi, True, scope_label)
    if col_off.button(
        f"⏸️ Disattiva tutti ({len(ids_attivi)})",
        disabled=not ids_attivi,
        width="stretch",
        help=f"Disattiva tutti i controlli visualizzati: {scope_label}",
    ):
        confirm_bulk_dialog(ids_attivi, False, scope_label)
    st.divider()

    # Legenda
    TYPE_DESCRIPTIONS_MAP = {
        "SAP_REF":      "Coerenza con le tabelle di riferimento SAP (es. T005S per paese/regione)",
        "EXISTENCE":    "Esistenza del dato obbligatorio o duplicazione non ammessa",
        "CROSS_TABLE":  "Coerenza referenziale tra tabelle dello stesso archivio ZIP",
        "CROSS_SOURCE": "Coerenza referenziale tra tabelle di archivi ZIP o sorgenti diversi",
        "EXT_REF":      "Verifica tramite servizi esterni (es. VIES EU, HMRC UK)",
    }
    with st.expander("ℹ️ Legenda tipologie controllo", expanded=False):
        header = "| Tipo | Descrizione |\n|------|-------------|"
        rows   = "\n".join(
            f"| **{ct}** | {TYPE_DESCRIPTIONS_MAP.get(ct, 'Tipo di controllo personalizzato')} |"
            for ct in check_types_db
        )
        st.markdown(f"{header}\n{rows}")

    # Card per ogni check con toggle
    TYPE_COLORS_MAP = {
        "SAP_REF":      "#4A90D9",
        "EXISTENCE":    "#E8A838",
        "CROSS_TABLE":  "#7B68EE",
        "CROSS_SOURCE": "#E05252",
        "EXT_REF":      "#2ECC71",
    }
    TYPE_ICONS_MAP = {
        "SAP_REF":      "🔵",
        "EXISTENCE":    "🟡",
        "CROSS_TABLE":  "🟣",
        "CROSS_SOURCE": "🔴",
        "EXT_REF":      "🟢",
    }
    FALLBACK_COLOR = "#AAAAAA"
    FALLBACK_ICON  = "⚪"

    for check_type in check_types_db:
        color = TYPE_COLORS_MAP.get(check_type, FALLBACK_COLOR)
        icon  = TYPE_ICONS_MAP.get(check_type, FALLBACK_ICON)
        label = f"{icon} {check_type}"
        df_type = df[df["check_type"] == check_type].sort_values("check_id")
        if df_type.empty:
            continue

        st.markdown(
            f'<h3 style="color:{color}; margin-top:16px;">'
            f'{label}</h3>',
            unsafe_allow_html=True,
        )

        for _, row in df_type.iterrows():
            check_id  = row["check_id"]
            is_active = bool(row["is_active"])
            severity  = row["severity"]
            sev_color = "#e24b4a" if severity == "Error" else "#E8A838"
            updated_at = row["updated_at"]

            with st.container(border=True):
                col_info, col_meta, col_toggle = st.columns([4, 3, 2])
                with col_info:
                    st.markdown(
                        f'<span style="font-size:18px; font-weight:700; color:#85B7EB;">'
                        f'{check_id}</span>'
                        f'&nbsp;&nbsp;<span style="font-size:12px; color:{sev_color}; '
                        f'font-weight:600;">{severity}</span>',
                        unsafe_allow_html=True,
                    )
                    st.markdown(
                        f'<span style="color:#EF9F27; font-size:14px;">'
                        f'{row["check_desc"]}</span>',
                        unsafe_allow_html=True,
                    )
                    category = str(row["category"] or "").strip() if pd.notna(row["category"]) else ""
                    if category:
                        label_cat = CATEGORY_LABELS.get(category)
                        st.caption(f"Categoria: **{category}**" + (f" — {label_cat}" if label_cat else ""))
                with col_meta:
                    st.markdown("<br>", unsafe_allow_html=True)
                    st.caption(f"Tabella: `{row['target_table']}`")
                    st.caption(f"Campo: `{row['target_field']}`")
                    # ref_table NULL arriva da pandas come NaN, che in un if risulta vero
                    if pd.notna(row["ref_table"]) and str(row["ref_table"]).strip():
                        st.caption(f"Ref: `{row['ref_table']}`")
                with col_toggle:
                    st.markdown("<br><br>", unsafe_allow_html=True)
                    new_state = st.toggle(
                        "Attivo",
                        value=is_active,
                        key=f"toggle_{check_id}_v{st.session_state.get('catalog_toggle_ver', 0)}",
                    )
                    if new_state != is_active:
                        save_state(check_id, new_state)
                        action = "attivato ✅" if new_state else "disattivato ⏸️"
                        st.toast(f"{check_id} {action}", icon="💾")
                        st.rerun()

                    supported = bool(row["exclude_supported"])
                    exclude   = bool(row["exclude_output"]) and supported
                    new_exclude = st.toggle(
                        "Escludi dall'output",
                        value=exclude,
                        disabled=not supported,
                        key=f"exclude_{check_id}_v{st.session_state.get('catalog_toggle_ver', 0)}",
                        help=(
                            "Se attivo, i record che non superano il controllo non vengono scritti "
                            "nei file di output per SAP e finiscono in out_source_mdg/discarded "
                            "(file <CHECK>_discarded.xlsx con il motivo). "
                            "Vale solo se il controllo è attivo. Effetto dal prossimo run."
                            if supported else
                            "Esclusione non disponibile: l'export di questo flusso non sa "
                            "escludere i record di questo controllo."
                        ),
                    )
                    if supported and new_exclude != exclude:
                        save_exclude(check_id, new_exclude)
                        action = "esclude i record in errore 🚫" if new_exclude else "non esclude più i record in errore"
                        st.toast(f"{check_id} {action} dall'output (dal prossimo run)", icon="💾")
                        st.rerun()
                    if exclude and not is_active:
                        st.caption("Check disattivato: nessuna esclusione")

            updated_str = updated_at.strftime('%d/%m/%Y %H:%M') if hasattr(updated_at, 'strftime') else str(updated_at)[:16]
            st.caption(f"Aggiornato il: {updated_str}")

with tab_controllo:
    render_tab_controllo()

# ===========================================================================
# TAB 2 — Import / Export
# ===========================================================================
with tab_backup:
    st.subheader("💾 Backup e ripristino del catalogo")
    st.caption("Esporta la configurazione dei check su file JSON oppure ripristinala da un backup.")
    if "catalog_import_msg" in st.session_state:
        st.success(st.session_state.pop("catalog_import_msg"))
    st.divider()

    # -----------------------------------------------------------------------
    # EXPORT
    # -----------------------------------------------------------------------
    st.markdown("#### ⬇️ Export")
    st.write("Scarica tutti i check in formato JSON — utile per backup o per inizializzare un nuovo ambiente.")

    if st.button("Genera file di export", width="content"):
        try:
            records = export_catalog()
            json_bytes = json.dumps(records, indent=2, default=str).encode("utf-8")

            st.success(f"✅ {len(records)} record pronti per il download.")
            df_export = pd.DataFrame(records)[
                ["check_id", "category", "check_type", "severity", "check_desc",
                 "target_table", "target_field", "ref_table", "is_active"]
            ]
            df_export.columns = [
                "Check ID", "Categoria", "Tipo", "Severità", "Descrizione",
                "Tabella", "Campo", "Rif.", "Attivo"
            ]
            st.dataframe(df_export, width="stretch", hide_index=True)

            st.download_button(
                label=f"📥 Scarica check_catalog.json ({len(records)} record)",
                data=json_bytes,
                file_name="check_catalog.json",
                mime="application/json",
            )
        except Exception as e:
            st.error(f"Errore export: {e}")

    st.divider()

    # -----------------------------------------------------------------------
    # IMPORT
    # -----------------------------------------------------------------------
    st.markdown("#### ⬆️ Import")
    st.write("Carica un file JSON esportato in precedenza. I record esistenti vengono aggiornati, i nuovi inseriti.")

    uploaded = st.file_uploader(
        "Seleziona check_catalog.json",
        type=["json"],
        key="catalog_upload",
    )

    if uploaded:
        try:
            records = json.loads(uploaded.read().decode("utf-8"))

            try:
                df_existing = run_query("SELECT check_id FROM stg.check_catalog")
                existing_ids = set(df_existing["check_id"].tolist()) if not df_existing.empty else set()
            except Exception:
                existing_ids = set()

            new_records = [r for r in records if r["check_id"] not in existing_ids]
            upd_records = [r for r in records if r["check_id"] in existing_ids]

            st.info(f"File caricato: **{len(records)} record** — 🟢 {len(new_records)} nuovi, 🟡 {len(upd_records)} da aggiornare.")

            rows_preview = []
            for r in records:
                rows_preview.append({
                    "Esito atteso":  "🟢 Nuovo" if r["check_id"] not in existing_ids else "🟡 Aggiornamento",
                    "Check ID":      r["check_id"],
                    "Categoria":     r.get("category", ""),
                    "Tipo":          r.get("check_type", ""),
                    "Severità":      r.get("severity", ""),
                    "Descrizione":   r.get("check_desc", ""),
                    "Tabella":       r.get("target_table", ""),
                    "Campo":         r.get("target_field", ""),
                    "Attivo":        r.get("is_active", True),
                })

            df_preview = pd.DataFrame(rows_preview)
            st.dataframe(df_preview, width="stretch", hide_index=True)

            if st.button("✅ Conferma import nel database", width="content"):
                ins, upd = upsert_catalog(records)
                st.session_state["catalog_import_msg"] = (
                    f"✅ Import completato — **{ins}** inseriti, **{upd}** aggiornati."
                )
                st.cache_data.clear()
                st.session_state["catalog_toggle_ver"] = st.session_state.get("catalog_toggle_ver", 0) + 1
                st.rerun()  # aggiorna anche il tab Controllo

        except json.JSONDecodeError:
            st.error("File JSON non valido.")
        except Exception as e:
            st.error(f"Errore import: {e}")
