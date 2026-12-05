"""
MDG — Migration Data Governance
Dashboard qualità dati — Home page
"""

import os
import sys
from pathlib import Path

# mdg_auth.py si trova in /app, un livello sopra /app/pages/
sys.path.insert(0, str(Path(__file__).parent.parent))

import streamlit as st
import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor
from mdg_auth import require_login, render_sidebar_menu
from mdg_env_ui import require_env, current_env, env_db_name
from mdg_export import issues_filename, issues_to_xlsx

st.set_page_config(
    page_title="Dashboard",
    page_icon="🔍",
    layout="wide",
)

require_login()
render_sidebar_menu()
require_env()   # ambiente SAP obbligatorio: senza, la pagina si ferma con un avviso

def get_db_params(env: str | None = None):
    return {
        "host":     os.environ["POSTGRES_HOST"],
        "port":     os.environ["POSTGRES_PORT"],
        "dbname":   env_db_name(env),        # database dell'ambiente SAP scelto
        "user":     os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }

def run_query(sql: str, params=None, env: str | None = None) -> pd.DataFrame:
    conn = psycopg2.connect(**get_db_params(env), cursor_factory=RealDictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return pd.DataFrame(rows)
    finally:
        conn.close()


def export_issues(check_id: str, source_table: str, description: str, category: str, env: str) -> bytes:
    """Excel dei record in Error/Warning di un controllo (stesso formato della pagina di dettaglio).

    L'ambiente va passato esplicitamente: il file è generato al clic, fuori dall'esecuzione
    della pagina, dove st.session_state (e quindi l'ambiente scelto) non è disponibile.
    """
    df_issues = run_query("""
        SELECT
            object_key  AS "Codice oggetto",
            status      AS "Stato",
            message     AS "Messaggio",
            zip_source  AS "File ZIP"
        FROM stg.check_results
        WHERE check_id = %s AND source_table = %s AND status IN ('Error', 'Warning')
        ORDER BY message, object_key
    """, (check_id, source_table), env=env)
    return issues_to_xlsx(df_issues, check_id, description, category)


# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------
st.markdown(
    '<h1 style="color:#38BDF8;">📊 MDG — Data Quality Dashboard </h1>',
    unsafe_allow_html=True,
)
st.caption(":yellow[Risultati dei controlli qualità dati per la migrazione ERP legacy → SAP S/4HANA.]")
st.divider()


try:
    df_run = run_query("""
        SELECT MAX(run_id) AS last_run, MAX(started_at) AS last_run_at
        FROM stg.pipeline_runs WHERE status != 'running'
    """)
    if not df_run.empty and df_run["last_run"].iloc[0]:
        run_id_val = df_run["last_run"].iloc[0]
        run_at_val = df_run["last_run_at"].iloc[0]
        run_at_str = run_at_val.strftime("%d/%m/%Y %H:%M:%S") if hasattr(run_at_val, "strftime") else str(run_at_val)[:19]
        st.markdown(
            f'<p style="font-size:15px; margin-bottom:4px;">'
            f'<strong>Ultimo run:</strong> '
            f'<code style="background:#1a472a; color:#4ade80; padding:2px 7px; border-radius:4px;">#{run_id_val}</code>'
            f'&nbsp;&nbsp;{run_at_str}</p>',
            unsafe_allow_html=True,
        )
except Exception:
    st.info("⚠️ Nessun dato disponibile. Avvia la pipeline Bruin per inizializzare il database.")
    st.stop()
st.divider()

# ---------------------------------------------------------------------------
# Filtro Categoria
# ---------------------------------------------------------------------------
df_categories = run_query(
    "SELECT DISTINCT category FROM stg.check_results ORDER BY category"
)
categories = (
    ["Tutti"] + list(df_categories["category"])
    if not df_categories.empty else ["Tutti"]
)

col_filter, col_type, col_status, _ = st.columns([2, 2, 3, 1])
with col_filter:
    selected_category = st.selectbox(
        "Filtra per categoria", options=categories, index=0
    )
with col_type:
    selected_type = st.selectbox(
        "Tipo controllo",
        options=["Tutti", "SAP_REF", "EXISTENCE", "CROSS_TABLE"],
        index=0,
    )
with col_status:
    # Stati di cui una card deve avere almeno un risultato per essere mostrata
    selected_status = st.multiselect(
        "Esito",
        options=["Error", "Warning", "Ok"],
        default=["Error", "Warning", "Ok"],
        help="Mostra solo i controlli con almeno un risultato negli stati scelti "
             "(es. solo Error: controlli con errori).",
    )

category_filter = None if selected_category == "Tutti" else selected_category
type_filter = None if selected_type == "Tutti" else selected_type
where_parts = []
if category_filter:
    where_parts.append("cr.category = %s")
if type_filter:
    where_parts.append("cc.check_type = %s")
where = ("WHERE " + " AND ".join(where_parts)) if where_parts else ""

# where_active: aggiunge sempre il filtro cc.is_active = TRUE
active_parts = where_parts + ["cc.is_active = TRUE"]
where_active = "WHERE " + " AND ".join(active_parts)
params_cat = tuple(
    [p for p in [category_filter, type_filter] if p is not None]
) or None

# ---------------------------------------------------------------------------
# KPI globali
# ---------------------------------------------------------------------------
df_kpi = run_query(f"""
    SELECT
        COUNT(*)                                        AS total,
        COUNT(*) FILTER (WHERE cr.status = 'Ok')        AS ok,
        COUNT(*) FILTER (WHERE cr.status = 'Error')     AS errors,
        COUNT(*) FILTER (WHERE cr.status = 'Warning')   AS warnings
    FROM stg.check_results cr
    JOIN stg.check_catalog cc ON cc.check_id = cr.check_id
    {where_active}
""", params_cat)

if not df_kpi.empty and int(df_kpi["total"].iloc[0]) > 0:
    total    = int(df_kpi["total"].iloc[0])
    ok       = int(df_kpi["ok"].iloc[0])
    errors   = int(df_kpi["errors"].iloc[0])
    warnings = int(df_kpi["warnings"].iloc[0])
    pct_ok   = round(ok / total * 100, 1)

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Controlli totali", total)
    c2.metric("✅ Ok",            ok)
    c3.metric("⚠️ Warning",       warnings)
    c4.metric("❌ Errori",        errors)
    c5.metric("% successo",       f"{pct_ok}%")
    st.divider()

# ---------------------------------------------------------------------------
# Card per ogni CHECK ID
# ---------------------------------------------------------------------------
df_checks = run_query(f"""
    SELECT
        cr.check_id,
        cr.source_table,
        cr.category,
        cc.check_desc,
        COUNT(*) FILTER (WHERE cr.status = 'Ok')      AS num_ok,
        COUNT(*) FILTER (WHERE cr.status = 'Warning')  AS num_warning,
        COUNT(*) FILTER (WHERE cr.status = 'Error')    AS num_error,
        COUNT(*)                                        AS total
    FROM stg.check_results cr
    JOIN stg.check_catalog cc ON cc.check_id = cr.check_id
    {where_active}
    GROUP BY cr.check_id, cr.source_table, cr.category, cc.check_desc
    ORDER BY cr.check_id
""", params_cat)

STATUS_COUNT_COL = {"Error": "num_error", "Warning": "num_warning", "Ok": "num_ok"}
checks_loaded = not df_checks.empty
if checks_loaded:
    status_cols = [STATUS_COUNT_COL[s] for s in selected_status]
    if status_cols:
        df_checks = df_checks[df_checks[status_cols].astype(int).sum(axis=1) > 0]
    else:
        df_checks = df_checks.iloc[0:0]

if not checks_loaded:
    st.info("Nessun risultato. Avvia la pipeline Bruin.")
elif df_checks.empty:
    st.info("Nessun controllo con risultati negli stati selezionati.")
else:
    label = (
        f"Categoria: {selected_category}"
        if selected_category != "Tutti"
        else "Tutti i controlli"
    )
    if len(selected_status) < 3:
        label += " — esito: " + ", ".join(selected_status)
    st.subheader(f"Risultati per controllo — {label} ({len(df_checks)})")

    for _, row in df_checks.iterrows():
        check_id    = row["check_id"]
        source_table = row["source_table"]
        category    = row["category"]
        num_ok      = int(row["num_ok"])
        num_warning = int(row["num_warning"])
        num_error   = int(row["num_error"])
        total       = int(row["total"])
        pct_error   = round(num_error / total * 100, 1) if total > 0 else 0
        description = row.get("check_desc") or "—"

        with st.container(border=True):
            col_info, col_ok, col_warn, col_err, col_btn = st.columns([4, 1, 1, 1, 1])

            with col_info:
                st.markdown(
                    f'<span style="font-size:26px; font-weight:700; color:#85B7EB;">'
                    f'{check_id}</span>',
                    unsafe_allow_html=True,
                )
                st.markdown(
                    f'<span style="color:#EF9F27; font-size:17px; font-weight:500;">{description}</span>',
                    unsafe_allow_html=True,
                )
                st.markdown(
                    f'<span style="font-size:12px; color:gray;">Tabella: </span>'
                    f'<code style="font-size:12px;">{source_table}</code>'
                    f'&nbsp;&nbsp;&nbsp;'
                    f'<span style="font-size:12px; color:gray;">Categoria: </span>'
                    f'<span style="font-size:14px; font-weight:600;">{category}</span>',
                    unsafe_allow_html=True,
                )

            with col_ok:
                st.markdown(
                    f'<div style="font-size:11px;color:gray;">✅ Ok</div>'
                    f'<div style="font-size:20px;font-weight:600;">{num_ok}</div>',
                    unsafe_allow_html=True)

            with col_warn:
                st.markdown(
                    f'<div style="font-size:11px;color:gray;">⚠️ Warning</div>'
                    f'<div style="font-size:20px;font-weight:600;">{num_warning}</div>',
                    unsafe_allow_html=True)

            with col_err:
                delta_html = f'<div style="font-size:11px;color:#e24b4a;">↑ {pct_error}%</div>' if num_error > 0 else ""
                st.markdown(
                    f'<div style="font-size:11px;color:gray;">❌ Errori</div>'
                    f'<div style="font-size:20px;font-weight:600;">{num_error}</div>'
                    f'{delta_html}',
                    unsafe_allow_html=True)

            with col_btn:
                st.markdown("<br>", unsafe_allow_html=True)
                if st.button(
                    "Check details",
                    key=f"btn_{check_id}_{source_table}_{category}",
                    type="primary" if (num_error > 0 or num_warning > 0) else "secondary",
                    use_container_width=True,
                ):
                    st.session_state["detail_check_id"]     = check_id
                    st.session_state["detail_source_table"] = source_table
                    st.switch_page("pages/1_check_results.py")

                if num_error > 0 or num_warning > 0:
                    st.download_button(
                        "⬇️ Excel errori",
                        # Il file viene generato solo al clic (callable senza argomenti)
                        data=lambda c=check_id, t=source_table, d=description, g=category,
                                    e=current_env():
                            export_issues(c, t, d, g, e),
                        file_name=issues_filename(check_id, source_table, current_env()),
                        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        key=f"xlsx_{check_id}_{source_table}_{category}",
                        use_container_width=True,
                    )
