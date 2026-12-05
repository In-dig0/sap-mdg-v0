"""
MDG — Migration Data Governance
POSIZIONE: mdg-v0/streamlit/app/pages/3_pipeline_admin.py

Pipeline Admin — Controllo pipeline e analisi log
"""

import re
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import requests
import streamlit as st
from mdg_auth import require_login, render_sidebar_menu, require_role
from mdg_env_ui import (require_env, api, current_env, env_info, env_color, env_db_name,  # ambiente SAP scelto
                        DEFAULT_ENV)

def is_admin() -> bool:
    """Ritorna True se l'utente corrente ha ruolo admin_role."""
    return st.session_state.get("mdg_role", "") == "admin_role"

st.set_page_config(
    page_title="Pipeline Admin",
    page_icon="⚙️",
    layout="wide",
)
require_role("it_role")
render_sidebar_menu()
require_env()   # ambiente SAP obbligatorio: senza, la pagina si ferma con un avviso

# ---------------------------------------------------------------------------
# Configurazione
# ---------------------------------------------------------------------------
API_BASE  = "http://mdg_fastapi:8000"
LOGS_DIR  = Path("/app/logs")

STATUS_COLORS = {
    "idle":    "🔵",
    "running": "🟡",
    "success": "🟢",
    "failed":  "🔴",
}

# ---------------------------------------------------------------------------
# Client API — tutte protette da try/except
# ---------------------------------------------------------------------------

def api_health():
    try:
        r = api.get(f"{API_BASE}/health", timeout=3)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)

def api_run_pipeline(force: bool = False, cleanup: bool = False, full: bool = False,
                     original_codes: bool = False):
    try:
        r = api.post(
            f"{API_BASE}/pipeline/run",
            params={"force": force, "cleanup": cleanup, "full": full, "original_codes": original_codes},
            timeout=5,
        )
        r.raise_for_status()
        return r.json(), None
    except requests.HTTPError as e:
        detail = e.response.json().get("detail", str(e))
        return None, detail
    except Exception as e:
        return None, str(e)

def api_status():
    try:
        r = api.get(f"{API_BASE}/pipeline/status", timeout=3)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)

def api_progress():
    try:
        r = api.get(f"{API_BASE}/pipeline/progress", timeout=3)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)

def api_logs(tail: int = 200):
    try:
        r = api.get(f"{API_BASE}/pipeline/logs", params={"tail": tail}, timeout=5)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)

def api_runs_history(limit: int = 20):
    try:
        r = api.get(f"{API_BASE}/pipeline/runs", params={"limit": limit}, timeout=5)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)

def api_delete_all_runs():
    try:
        r = api.delete(f"{API_BASE}/pipeline/runs", timeout=5)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)

def api_create_semaphore():
    try:
        r = api.post(f"{API_BASE}/pipeline/semaphore", timeout=3)
        return r.json(), None
    except Exception as e:
        return None, str(e)

def api_delete_semaphore():
    try:
        r = api.delete(f"{API_BASE}/pipeline/semaphore", timeout=3)
        return r.json(), None
    except Exception as e:
        return None, str(e)


FOLDER_ENDPOINT = {}   # popolato dinamicamente da api_get_folders()

def api_get_folders() -> list[dict]:
    """Chiama GET /files/folders e ritorna la lista delle cartelle registrate in FastAPI."""
    try:
        r = api.get(f"{API_BASE}/files/folders", timeout=3)
        r.raise_for_status()
        return r.json()          # [{endpoint, label, semaphore, exists}, ...]
    except Exception:
        return []


def api_list_files(endpoint: str):
    """endpoint: chiave del FOLDER_REGISTRY FastAPI (es. 'inbox', 'sap', 'others')"""
    try:
        r = api.get(f"{API_BASE}/files/{endpoint}", timeout=5)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)

def api_inbox():
    return api_list_files("inbox")

def api_delete_file(filename: str, endpoint: str = "inbox"):
    try:
        r = api.delete(f"{API_BASE}/files/{endpoint}/{quote(filename, safe='')}", timeout=5)
        r.raise_for_status()
        return r.json(), None
    except requests.HTTPError as e:
        return None, e.response.json().get("detail", str(e))
    except Exception as e:
        return None, str(e)

def api_delete_all_files(endpoint: str = "inbox"):
    try:
        r = api.delete(f"{API_BASE}/files/{endpoint}", timeout=5)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)

def api_raw_sources():
    """GET /db/raw/sources — file ZIP con dati caricati in raw."""
    try:
        r = api.get(f"{API_BASE}/db/raw/sources", timeout=30)
        r.raise_for_status()
        return r.json().get("sources", []), None
    except Exception as e:
        return [], str(e)

def api_ref_tables():
    """GET /db/ref/tables — tabelle SAP dello schema ref con righe, ultimo caricamento e file."""
    try:
        r = api.get(f"{API_BASE}/db/ref/tables", timeout=60)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return {}, str(e)

def api_delete_raw_source(source: str):
    """DELETE /db/raw/sources/{source} — elimina da raw (e i NEW orfani in stg) i dati di uno ZIP."""
    try:
        r = api.delete(f"{API_BASE}/db/raw/sources/{quote(source, safe='')}", timeout=60)
        r.raise_for_status()
        return r.json(), None
    except requests.HTTPError as e:
        return None, e.response.json().get("detail", str(e))
    except Exception as e:
        return None, str(e)

def api_get_code_list(path: str):
    """GET /db/{path} — elenco di codici (export-filter, export-filter-ordini, export-exclude-add, ...)."""
    try:
        r = api.get(f"{API_BASE}/db/{path}", timeout=10)
        r.raise_for_status()
        return r.json().get("kunnr", []), None
    except Exception as e:
        return [], str(e)

def api_set_code_list(path: str, codes: list[str]):
    """PUT /db/{path} — sostituisce l'elenco (lista vuota = elenco svuotato)."""
    try:
        r = api.put(f"{API_BASE}/db/{path}", json={"kunnr": codes}, timeout=10)
        r.raise_for_status()
        return r.json().get("kunnr", []), None
    except requests.HTTPError as e:
        return None, e.response.json().get("detail", str(e))
    except Exception as e:
        return None, str(e)

CUSTOMER_COLUMN = ("Codice cliente (KUNNR)", "Codice cliente come nel file ERP, con gli zeri iniziali (es. 07010005)",
                   "clienti")
ORDER_COLUMN    = ("Numero ordine (EBELN)", "Numero ordine come nel file DM27, con il prefisso della divisione "
                   "(es. IT11-A0251057)", "ordini")


def code_list_section(path: str, title: str, icon: str, caption: str, active_label: str,
                      column: tuple = CUSTOMER_COLUMN):
    """Elenco di codici in un expander chiuso; il titolo indica se l'elenco è attivo."""
    codes, err = api_get_code_list(path)
    if err:
        stato = "non disponibile"
    elif codes:
        stato = f"attivo, {len(codes)} codici"
    else:
        stato = "vuoto"
    # key: l'expander resta aperto anche quando il titolo cambia dopo un salvataggio
    with st.expander(f"{title} — {stato}", icon=icon, key=f"{path}_expander"):
        st.caption(caption)
        render_code_list(path, active_label, codes, err, column)

def render_code_list(path: str, active_label: str, codes: list[str], err: str | None,
                     column: tuple = CUSTOMER_COLUMN):
    """Editor di un elenco di codici (clienti, ordini) salvato tramite API (/db/{path})."""
    col_name, col_help, noun = column
    if err:
        st.warning(f"Impossibile leggere l'elenco: {err}")
        return
    if codes:
        st.info(f"{active_label} — {len(codes)} {noun}: {', '.join(codes)}")
    else:
        st.caption("Elenco vuoto.")
    ver = st.session_state.get(f"{path}_ver", 0)
    edited = st.data_editor(
        pd.DataFrame({col_name: codes}, dtype="string"),
        num_rows="dynamic",
        hide_index=True,
        key=f"{path}_editor_{ver}",
        column_config={col_name: st.column_config.TextColumn(help=col_help)},
    )
    col_save, col_clear, _ = st.columns([1, 1, 4])
    if col_save.button("💾 Salva elenco", type="primary", key=f"{path}_save"):
        new_codes = [str(c).strip() for c in edited[col_name].dropna() if str(c).strip()]
        _, err = api_set_code_list(path, new_codes)
        if err:
            st.error(f"Errore salvataggio: {err}")
        else:
            st.session_state[f"{path}_ver"] = ver + 1
            st.rerun()
    if col_clear.button("🧹 Svuota elenco", disabled=not codes, key=f"{path}_clear"):
        _, err = api_set_code_list(path, [])
        if err:
            st.error(f"Errore: {err}")
        else:
            st.session_state[f"{path}_ver"] = ver + 1
            st.rerun()

@st.dialog("Elimina dati dal database")
def confirm_delete_raw_source(src: dict):
    st.write(f"Vuoi eliminare dal database tutti i dati caricati dal file **{src['source']}**?")
    st.dataframe(
        pd.DataFrame(src["tables"]).rename(columns={"table": "Tabella raw", "rows": "Righe"}),
        hide_index=True, width="stretch",
    )
    st.caption(
        f"Totale: {src['rows']} righe in raw. Verranno eliminati anche i record in stato NEW "
        "delle tabelle _STG che non hanno più corrispondenza in raw. "
        "Le tabelle prd si aggiornano al prossimo run della pipeline. Operazione non annullabile."
    )
    col_ok, col_cancel = st.columns(2)
    if col_ok.button("🗑️ Elimina", type="primary", width="stretch"):
        res, e = api_delete_raw_source(src["source"])
        if e:
            st.error(f"Errore: {e}")
        else:
            st.session_state["raw_source_msg"] = res["message"]
            st.rerun()
    if col_cancel.button("Annulla", width="stretch"):
        st.rerun()

def api_upload_file(file_bytes: bytes, filename: str, endpoint: str = "inbox"):
    try:
        r = api.post(
            f"{API_BASE}/files/{endpoint}/upload",
            files={"file": (filename, file_bytes)},
            timeout=30,
        )
        r.raise_for_status()
        return r.json(), None
    except requests.HTTPError as e:
        return None, e.response.json().get("detail", str(e))
    except Exception as e:
        return None, str(e)



# ---------------------------------------------------------------------------
# Helpers log
# ---------------------------------------------------------------------------

PHASES = {"setup": "Preparazione", "ingestion": "Caricamento file", "stg": "Controlli",
          "prd": "Merge ed export"}
# Oltre questa durata l'asset in esecuzione è evidenziato (l'ingestione dura di norma 2-3 minuti)
SLOW_ASSET_S = {"ingestion": 300}
SLOW_ASSET_DEFAULT_S = 120
MAX_RUNNING_SHOWN = 5   # Bruin esegue molti check in parallelo: si mostrano i più lunghi


def env_banner_html(env: str, big: bool = False) -> str:
    """Riquadro con l'ambiente SAP in giallo e il bordo del colore dell'ambiente."""
    info  = env_info(env)
    label = "Predefinito (mdg)" if env == DEFAULT_ENV else env
    desc  = info.get("description") or ""
    size  = "2.1rem" if big else "1.6rem"
    return (f'<div style="border:3px solid {env_color(env)};border-radius:10px;padding:10px 18px;'
            f'margin:6px 0 14px 0;background:rgba(250,204,21,0.06)">'
            f'<div style="font-size:0.85rem;opacity:0.8">Ambiente SAP del run</div>'
            f'<div style="color:#FACC15;font-size:{size};font-weight:800;line-height:1.2">{label}</div>'
            f'<div style="font-size:0.85rem;opacity:0.8">{desc + " — " if desc else ""}'
            f'database <code>{env_db_name(env)}</code></div></div>')


RUN_DIALOG_KEY = "run_dialog_opts"   # opzioni del run in attesa di conferma (finestra aperta)


def close_run_dialog():
    st.session_state.pop(RUN_DIALOG_KEY, None)
    st.session_state.pop("confirm_default_env", None)


@st.dialog("Conferma avvio pipeline", width="large", on_dismiss=close_run_dialog)
def confirm_run_dialog(opts: dict):
    """Finestra di conferma: ambiente in evidenza, opzioni scelte; per il predefinito una spunta in più."""
    env = current_env()
    st.markdown(env_banner_html(env, big=True), unsafe_allow_html=True)
    out_dir = "out_source_mdg" + ("" if env == DEFAULT_ENV else f"/{env}")
    st.markdown(f"Output in **{out_dir}**")
    labels = {"force": "Ignora file semaforo", "cleanup": "Svuota inbox post-run",
              "full": "Estrazione full (file da NON caricare in SAP)",
              "original_codes": "Codice BP originale (file da NON caricare in SAP)"}
    chosen = [labels[k] for k, v in opts.items() if v]
    st.markdown("Opzioni del run: " + (", ".join(f"**{c}**" for c in chosen) if chosen else "nessuna"))

    confirmed = True
    if env == DEFAULT_ENV:
        st.error("⚠️ **Ambiente predefinito (database mdg)**: non corrisponde a un sistema SAP. "
                 "Per lavorare su un sistema SAP scegli l'ambiente (es. DS4-200) nella barra laterale.")
        confirmed = st.checkbox("Confermo di voler lanciare il run sull'ambiente predefinito",
                                key="confirm_default_env")

    c1, c2 = st.columns(2)
    if c1.button("🚀 Conferma e avvia", type="primary", use_container_width=True, disabled=not confirmed):
        result, err = api_run_pipeline(**opts)
        st.session_state["run_launch"] = {"env": env, "opts": opts, "result": result, "err": err}
        close_run_dialog()
        st.rerun()
    if c2.button("Annulla", use_container_width=True):
        close_run_dialog()
        st.rerun()


def format_duration(seconds: float) -> str:
    seconds = int(seconds)
    return f"{seconds // 60} min {seconds % 60:02d} s" if seconds >= 60 else f"{seconds} s"


def render_progress(running: bool):
    """Barra di avanzamento e asset in esecuzione, ricavati dal log del run (API /pipeline/progress)."""
    progress, err = api_progress()
    if err or not progress or not progress.get("total"):
        if running:
            st.info("⏳ Pipeline in esecuzione: avvio in corso...")
        return
    total, finished, failed = progress["total"], progress["finished"], progress["failed"]
    done = finished + len(failed)
    if running:
        st.progress(min(done / total, 1.0), text=f"**{done} di {total} asset** completati ({done * 100 // total}%)")
    else:
        note = " (gli asset a valle di uno fallito non vengono eseguiti)" if failed else ""
        st.caption(f"Asset eseguiti: {finished} completati, {len(failed)} falliti su {total}{note}")
    if failed:
        st.error("Asset falliti: " + ", ".join(f"`{a}`" for a in failed))
    if not running:
        return

    current = progress["running"]
    if not current:
        return
    phases = sorted({PHASES.get(r["asset"].split(".")[0], r["asset"].split(".")[0]) for r in current})
    st.markdown(f"**Fase:** {' / '.join(phases)} — **in esecuzione ({len(current)}):**")
    for r in current[:MAX_RUNNING_SHOWN]:
        slow_s = SLOW_ASSET_S.get(r["asset"].split(".")[0], SLOW_ASSET_DEFAULT_S)
        name = f"**{r['check_id']}** — {r['check_desc']}" if r.get("check_desc") else f"`{r['asset']}`"
        line = f"{name} · da {format_duration(r['elapsed_s'])}"
        if r["elapsed_s"] >= slow_s:
            st.warning(f"⏱️ {line} (oltre {slow_s // 60} min: verificare se è bloccato)")
        else:
            st.markdown(f"- {line}")
    if len(current) > MAX_RUNNING_SHOWN:
        st.caption(f"e altri {len(current) - MAX_RUNNING_SHOWN} asset in esecuzione")


def colorize_line(line: str) -> str:
    # Nome file XLSX o ZIP (=== XLSX: ... === o === ZIP: ... ===)
    if re.search(r"===\s*(XLSX|ZIP):.+===", line):
        escaped = line.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        return (
            f'<span style="color:#60c8f5; font-weight:700; '
            f'text-decoration:underline;">{escaped}</span>'
        )
    # Nome file CSV (-> S_MARA.csv)
    elif re.search(r"->\s*\S+\.csv", line, re.IGNORECASE):
        escaped = line.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        return f'<span style="color:#a78bfa;">{escaped}</span>'
    elif "done_with_errors" in line:
        color = "#EF9F27"
    # Rosso: errori veri (asset falliti, eccezioni, livello ERROR, es. righe scartate in
    # ingestione). Non la parola "errori" nei messaggi dei check, che sono avvisi [WARN]
    elif ("FAIL" in line or "[ERROR]" in line or "Failed:" in line or "Traceback" in line
          or re.search(r"\w*(Error|Exception)\b|\.errors\.\w+", line)):
        color = "#e24b4a"
    elif "PASS" in line:
        color = "#4ade80"
    elif "[WARNING]" in line or "[WARN]" in line or "WARN" in line:
        color = "#EF9F27"
    elif "[INFO]" in line:
        color = "#a0aec0"
    else:
        color = "#e2e8f0"
    escaped = line.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return f'<span style="color:{color};">{escaped}</span>'

def render_log_html(lines: list[str]) -> None:
    html = "<br>".join(colorize_line(l) for l in lines)
    st.markdown(
        f'<div style="background:#0f1117; padding:16px; border-radius:8px; '
        f'font-family:monospace; font-size:12px; line-height:1.6; '
        f'overflow-x:auto; max-height:550px; overflow-y:auto;">'
        f'{html}</div>',
        unsafe_allow_html=True,
    )

def format_log_label(path: Path) -> str:
    name  = path.stem
    match = re.match(r"(\d{4})_(\d{2})_(\d{2})_(\d{2})_(\d{2})_(\d{2})", name)
    if match:
        y, mo, d, h, mi, s = match.groups()
        size_kb = path.stat().st_size // 1024
        return f"{d}/{mo}/{y} {h}:{mi}:{s}  —  {size_kb} KB"
    return path.name

# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------
st.markdown(
    '<h1 style="color:#38BDF8;">⚙️ MDG — Pipeline Admin </h1>',
    unsafe_allow_html=True,
)
st.caption(":yellow[Controllo pipeline e analisi log.]")
st.divider()

# ---------------------------------------------------------------------------
# Tab principali
# ---------------------------------------------------------------------------
tab_ctrl, tab_sftp, tab_storico, tab_log_file = st.tabs([
    "▶️  Controllo",
    "📂  SFTP",
    "🗂️  Storico run",
    "📄  Analisi log",
])

# ===========================================================================
# TAB 1 — CONTROLLO
# ===========================================================================
with tab_ctrl:

    st.divider()

    # ── 1. Avvia pipeline ────────────────────────────────────────────────
    st.subheader("▶️ Avvia pipeline")
    st.markdown(env_banner_html(current_env()), unsafe_allow_html=True)
    st.caption("Database, cartelle SFTP e stato dei controlli dell'ambiente scelto nella barra laterale.")

    col_opt_left, col_opt_right = st.columns(2)
    with col_opt_left:
        force_mode = st.checkbox("Ignora file semaforo", value=False,
                                 help="Avvia la pipeline solo se è presente un file semaforo nella inbox ('DATASET_READY.txt').")
        cleanup_mode = st.checkbox("Svuota inbox post-run", value=False,
                                   help="Cancella tutti i file dalla cartella inbox se la pipeline termina con successo (exit code 0)")
    with col_opt_right:
        full_mode = st.checkbox(
            "Estrazione full", value=False,
            help="Estrae tutti i record dei flussi, anche gli oggetti già presenti in SAP (BP in "
                 "SAP_EXPORT_BUT000, info record cliente-materiale in SAP_EXPORT_KNMT, materiali in "
                 "SAP_EXPORT_MARC). Restano le esclusioni dei controlli. I file hanno _MDGOUT_FULL_ "
                 "nel nome: non sono da caricare in SAP.")
        original_mode = st.checkbox(
            "Codice BP originale", value=False,
            help="Scrive i BP (clienti, destinatari merci, fornitori) con il codice del vecchio ERP, "
                 "senza la trascodifica nel codice SAP di SAP_EXPORT_BUT000. I file hanno _MDGOUT_ORIG_ "
                 "nel nome: non sono da caricare in SAP.")

    col_left, col_center, col_right = st.columns([2, 3, 2])
    with col_center:
        avvia = st.button("🚀 Avvia Pipeline MDG", use_container_width=True, type="primary")

    if avvia:
        st.session_state[RUN_DIALOG_KEY] = {"force": force_mode, "cleanup": cleanup_mode,
                                            "full": full_mode, "original_codes": original_mode}
    if RUN_DIALOG_KEY in st.session_state:
        confirm_run_dialog(st.session_state[RUN_DIALOG_KEY])

    # Esito dell'avvio confermato nella finestra di dialogo
    launch = st.session_state.pop("run_launch", None)
    if launch:
        result, err = launch["result"], launch["err"]
        cleanup_mode, full_mode = launch["opts"]["cleanup"], launch["opts"]["full"]
        original_mode = launch["opts"]["original_codes"]
        if err:
            st.error(f"Errore avvio: {err}")
        else:
            st.success(f"Pipeline avviata sull'ambiente {launch['env']} — Run ID: `{result['run_id']}`")
            if cleanup_mode:
                st.info("🧹 Cleanup inbox attivo: i file verranno eliminati al termine se Bruin ha successo.")
            if full_mode or original_mode:
                st.info("📦 Opzioni del run: "
                        + ", ".join(filter(None, ["estrazione full" if full_mode else "",
                                                  "codice BP originale" if original_mode else ""]))
                        + " — i file di output hanno l'etichetta nel nome e non sono da caricare in SAP.")
            st.session_state["active_run_id"] = result["run_id"]

    st.divider()

    # ── 2. Stato run corrente ─────────────────────────────────────────────
    st.subheader("📊 Stato run corrente")

    status_data, err = api_status()
    is_running = not err and status_data.get("status") == "running"

    # Solo questa sezione si aggiorna ogni 5 secondi mentre la pipeline gira
    @st.fragment(run_every=5 if is_running else None)
    def render_run_status():
        status_data, err = api_status()
        if err:
            st.warning(f"Impossibile recuperare lo stato: {err}")
            return
        status = status_data.get("status", "idle")
        if is_running and status != "running":
            st.rerun()       # run terminato: ricarica la pagina (ferma l'aggiornamento automatico)
        icon = STATUS_COLORS.get(status, "⚪")
        st.markdown(f"### {icon} `{status.upper()}`")

        if status_data.get("run_id"):
            c1, c2, c3 = st.columns(3)
            c1.metric("Run ID",    status_data["run_id"])
            dur = status_data.get("duration_s")
            c2.metric("Durata",    format_duration(dur) if dur else "—")
            c3.metric("Exit code", status_data.get("exit_code", "—"))

        if status_data.get("error_msg"):
            st.error(status_data["error_msg"])

        if status_data.get("run_id"):
            render_progress(status == "running")

    render_run_status()

    st.divider()

    # ── 3. Elenchi di codici per gli export ─────────────────────────────
    st.subheader("📋 Elenchi per gli export")
    st.caption("Elenchi manuali letti dagli export al prossimo run della pipeline.")
    code_list_section(
        "export-filter", "Estrazione ristretta (test)", ":material/science:",
        "Se l'elenco contiene codici cliente, la pipeline genera **anche** gli ZIP con i soli clienti indicati "
        "(anagrafica clienti, gestione credito e interlocutori) nella cartella **out_source_mdg/test**. "
        "I destinatari merci non sono inclusi: devono essere già caricati in SAP e presenti in SAP_EXPORT_BUT000. "
        "Per i clienti estesi a fornitori (**DM06-05a**) è incluso il fornitore se nell'elenco c'è il suo "
        "cliente di riferimento oppure il suo codice fornitore (LIFNR). "
        "Gli ZIP completi in out_source_mdg non cambiano. Elenco vuoto = nessuna estrazione ristretta.",
        "Estrazione ristretta **attiva**",
    )
    code_list_section(
        "export-filter-ordini", "Estrazione ristretta ordini di acquisto (test)", ":material/science:",
        "Se l'elenco contiene numeri d'ordine, la pipeline genera **anche** lo ZIP **DM27_MM-OrdAcq** con i soli "
        "ordini indicati (testate, testi, posizioni, schedulazioni, componenti e imputazioni) nella cartella "
        "**out_source_mdg/test**. Si possono incollare più numeri da Excel. "
        "Lo ZIP completo in out_source_mdg non cambia. Elenco vuoto = nessuna estrazione ristretta.",
        "Estrazione ristretta ordini **attiva**",
        ORDER_COLUMN,
    )
    code_list_section(
        "export-exclude-add", "Clienti con interlocutori e credito già caricati in SAP", ":material/task_alt:",
        "I clienti dell'elenco sono esclusi dagli ZIP **DM06-03b** (interlocutori) e **DM06-07a** "
        "(gestione credito), che si caricano in SAP con un job di aggiornamento. "
        "Negli ZIP di creazione (vettori, DM, clienti) i Business Partner già presenti in "
        "SAP_EXPORT_BUT000 sono invece esclusi in automatico.",
        "Esclusione **attiva**",
    )
    code_list_section(
        "export-exclude-fornitori-cli", "Fornitori da clienti (DM06-05a) già caricati in SAP", ":material/task_alt:",
        "I fornitori dell'elenco sono esclusi da tutti i file dello ZIP **DM06-05a** e riportati nel "
        "riepilogo DM06-05a-ZBP-FornitoriCli_gia_in_SAP.xlsx. Indicare il codice cliente di riferimento "
        "(REF_KUNNR) oppure il codice fornitore (LIFNR). Serve perché il BP è già in SAP_EXPORT_BUT000 "
        "come cliente: l'esclusione automatica non riconosce l'estensione a fornitore già caricata.",
        "Esclusione **attiva**",
    )

    st.divider()

    # ── 4. Stato sistema ─────────────────────────────────────────────────
    with st.expander("🩺 Stato sistema", expanded=False):
        health, err = api_health()
        if err:
            st.error(f"API non raggiungibile: {err}")
        else:
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("API",      health.get("api", "?"))
            c2.metric("Postgres", health.get("postgres", "?"))
            c3.metric("Bruin",    health.get("bruin", "?"))
            sem_ok = health.get("semaphore", False)
            c4.metric("Semaforo", "✅ Presente" if sem_ok else "❌ Assente")

            # Gestione semaforo inline
            if not err:
                s1, s2 = st.columns([1, 1])
                if not sem_ok:
                    if s1.button("➕ Crea semaforo (test)", use_container_width=True):
                        _, e = api_create_semaphore()
                        st.toast("Semaforo creato ✅" if not e else f"Errore: {e}")
                        st.rerun()
                else:
                    if s2.button("🗑️ Rimuovi semaforo", use_container_width=True):
                        _, e = api_delete_semaphore()
                        st.toast("Semaforo rimosso" if not e else f"Errore: {e}")
                        st.rerun()

    # ── 5. Tabelle SAP caricate (schema ref) ─────────────────────────────
    with st.expander("🗃️ Tabelle SAP caricate (schema ref)", expanded=False):
        st.caption("Tabelle di controllo SAP caricate dai file XLSX di **in_source_sap**. "
                   "Se il file non è più nella cartella, la pipeline non ricarica la tabella e usa "
                   "i dati dell'ultimo caricamento: togliere i file che non cambiano rende il run più veloce.")
        ref_data, err = api_ref_tables()
        if err:
            st.error(f"Impossibile leggere le tabelle ref: {err}")
        elif not ref_data.get("tables"):
            st.info("Nessuna tabella nello schema ref: al primo run servono i file XLSX in in_source_sap.")
        else:
            ref_df = pd.DataFrame(ref_data["tables"])
            ref_df["loaded_at"] = (pd.to_datetime(ref_df["loaded_at"], utc=True, errors="coerce")
                                   .dt.tz_convert("Europe/Rome"))
            ref_df["file_in_cartella"] = ref_df["file"].notna()
            loaded = ref_df[ref_df["rows"] > 0]
            m1, m2, m3, m4 = st.columns(4)
            m1.metric("Tabelle caricate", len(loaded))
            m2.metric("Righe totali", f"{int(loaded['rows'].sum()):,}".replace(",", "."))
            m3.metric("Con file in cartella", int(loaded["file_in_cartella"].sum()))
            oldest = loaded["loaded_at"].min()
            m4.metric("Caricamento più vecchio",
                      oldest.strftime("%d/%m/%Y") if pd.notna(oldest) else "—")

            show_empty = st.toggle("Mostra anche le tabelle vuote", value=False, key="ref_show_empty",
                                   help="Tabelle senza righe: residui di caricamenti di prova o file vuoti.")
            view = ref_df if show_empty else loaded
            st.dataframe(
                view[["table", "rows", "loaded_at", "file_in_cartella", "source"]],
                hide_index=True, use_container_width=True,
                column_config={
                    "table":            st.column_config.TextColumn("Tabella"),
                    "rows":             st.column_config.NumberColumn("Righe", format="localized"),
                    "loaded_at":        st.column_config.DatetimeColumn("Ultimo caricamento",
                                                                        format="DD/MM/YYYY HH:mm"),
                    "file_in_cartella": st.column_config.CheckboxColumn(
                        "File in cartella", help="File XLSX presente in in_source_sap: ricaricato a ogni run"),
                    "source":           st.column_config.TextColumn("File di origine"),
                },
            )
            if ref_data.get("files_without_table"):
                st.warning("File in in_source_sap non ancora caricati (verranno caricati al prossimo run): "
                           + ", ".join(ref_data["files_without_table"]))


# ===========================================================================
# TAB 2 — SFTP
# ===========================================================================
with tab_sftp:

    # Recupera le cartelle registrate in FastAPI
    folders = api_get_folders()

    if not folders:
        st.warning("Impossibile recuperare le cartelle SFTP dall'API. Verifica che FastAPI sia raggiungibile.")

    # Cartelle di ingresso (file per MDG) e di uscita (output di MDG), scelte in due passi
    # per non confonderle: prima la direzione, poi la cartella
    folder_semaphore  = {f["endpoint"]: f["semaphore"] for f in folders}
    folder_readonly   = {f["endpoint"]: f.get("readonly", False) for f in folders}
    groups = {
        "in":  {f["label"]: f["endpoint"] for f in folders if f.get("direction", "in") == "in"},
        "out": {f["label"]: f["endpoint"] for f in folders if f.get("direction") == "out"},
    }
    direction = st.radio(
        "Direzione",
        options=["in", "out"],
        format_func=lambda d: "📥 INGRESSO — file da caricare in MDG" if d == "in"
                              else "📤 USCITA — file generati da MDG",
        horizontal=True,
        key="sftp_direction",
    )
    is_out = direction == "out"
    folder_options = groups[direction]
    if is_out:
        st.success("📤 **Cartelle di USCITA**: ZIP per SAP, scarti e riepiloghi prodotti dalla pipeline. "
                   "Qui non si caricano file.", icon=":material/output:")
    else:
        st.info("📥 **Cartelle di INGRESSO**: estrazioni dell'ERP e tabelle di controllo da caricare in MDG.",
                icon=":material/input:")

    sel_col, _ = st.columns([3, 3])
    selected_label = sel_col.radio(
        "Cartella",
        options=list(folder_options.keys()),
        horizontal=True,
        key=f"sftp_folder_sel_{direction}",
    )
    endpoint = folder_options[selected_label]
    has_semaphore = folder_semaphore.get(endpoint, False)
    is_readonly   = folder_readonly.get(endpoint, False)

    st.divider()
    folder_data, err = api_list_files(endpoint)

    if err:
        st.warning(f"Impossibile leggere la cartella: {err}")
    elif not folder_data or folder_data.get("count", 0) == 0:
        st.info(f"La cartella {selected_label} è vuota.")
        col_ri, _ = st.columns([1, 4])
        if col_ri.button("🔄 Aggiorna", key="sftp_refresh_empty"):
            st.rerun()
    else:
        files       = folder_data["files"]
        total_kb    = sum(f["size_kb"] for f in files)
        sem_present = any(f.get("is_semaphore") for f in files)

        if has_semaphore:
            i1, i2, i3 = st.columns(3)
            i1.metric("File presenti",   folder_data["count"])
            i2.metric("Dimensione tot.", f"{total_kb:.1f} KB")
            i3.metric("Semaforo",        "✅ Presente" if sem_present else "❌ Assente")
        else:
            i1, i2 = st.columns(2)
            i1.metric("File presenti",   folder_data["count"])
            i2.metric("Dimensione tot.", f"{total_kb:.1f} KB")

        st.divider()
        h1, h2, h3, h4, h5, h6 = st.columns([3, 1, 1, 2, 1, 1])
        h1.markdown("**Nome file**"); h2.markdown("**Tipo**")
        h3.markdown("**Dim. (KB)**"); h4.markdown("**Modificato**")
        h5.markdown("**Download**");  h6.markdown("**Elimina**")
        st.divider()

        for f in files:
            c1, c2, c3, c4, c5, c6 = st.columns([3, 1, 1, 2, 1, 1])
            c1.write(f["name"])
            c2.write(f["type"])
            c3.write(f["size_kb"])
            c4.write(f["modified_at"].replace("T", " ")[:19])

            # Pulsante download: recupera il file via API
            dl_url = f"{API_BASE}/files/{endpoint}/download/{quote(f['name'], safe='')}"
            try:
                dl_resp = api.get(dl_url, timeout=15)
                dl_resp.raise_for_status()
                c5.download_button(
                    label="⬇️",
                    data=dl_resp.content,
                    file_name=f["name"],
                    mime="application/octet-stream",
                    key=f"dl_{endpoint}_{f['name']}",
                    help=f"Scarica {f['name']}",
                )
            except Exception:
                c5.write("—")

            # Pulsante elimina: nascosto per cartelle readonly
            if not is_readonly:
                if c6.button("🗑️", key=f"del_{endpoint}_{f['name']}", help=f"Elimina {f['name']}"):
                    _, e = api_delete_file(f["name"], endpoint)
                    if e:
                        st.error(f"Errore: {e}")
                    else:
                        st.toast(f"✅ '{f['name']}' eliminato.")
                        st.rerun()
            else:
                c6.write("—")

        st.divider()
        col_ri, col_del, _ = st.columns([1, 1, 3])
        if col_ri.button("🔄 Aggiorna", key="sftp_refresh"):
            st.rerun()
        if not is_readonly:
            svuota_label = f"🗑️ Svuota {selected_label}"
            confirm_key  = f"confirm_delete_all_{endpoint}"
            if col_del.button(svuota_label, type="secondary", key=f"svuota_{endpoint}"):
                if st.session_state.get(confirm_key):
                    _, e = api_delete_all_files(endpoint)
                    if e:
                        st.error(f"Errore: {e}")
                    else:
                        st.toast(f"✅ {selected_label} svuotata.")
                    st.session_state.pop(confirm_key, None)
                    st.rerun()
                else:
                    st.session_state[confirm_key] = True
                    st.warning(f"⚠️ Clicca di nuovo **{svuota_label}** per confermare.")

    st.divider()
    if is_out:
        st.caption(f"ℹ️ **{selected_label}** è una cartella di uscita: i file sono generati dalla pipeline "
                   "e si possono scaricare o eliminare, non caricare.")
    elif not is_readonly:
        upload_types = ["zip", "csv", "txt"] if has_semaphore else ["xlsx", "csv"]
        with st.expander(f"⬆️ Upload in {selected_label}", expanded=False):
            st.caption(f"Carica file direttamente nella cartella **{selected_label}** senza usare un client SFTP.")
            uploaded_files = st.file_uploader(
                "Seleziona file da caricare",
                type=upload_types,
                accept_multiple_files=True,
                key=f"upload_{endpoint}",
            )
            if uploaded_files:
                if st.button("⬆️ Carica", type="primary", key=f"btn_upload_{endpoint}"):
                    ok_count = 0
                    for uf in uploaded_files:
                        _, e = api_upload_file(uf.read(), uf.name, endpoint)
                        if e:
                            st.error(f"Errore su '{uf.name}': {e}")
                        else:
                            ok_count += 1
                    if ok_count:
                        st.success(f"✅ {ok_count} file caricati in {selected_label}.")
                        st.rerun()
    else:
        st.info(f"ℹ️ La cartella **{selected_label}** è di sola lettura (output pipeline). Upload e cancellazione non disponibili.")

    # -----------------------------------------------------------------------
    # Dati in database per file ZIP (solo cartella inbox)
    # Cancellare uno ZIP dalla cartella NON ne rimuove i dati da raw: si fa qui.
    # -----------------------------------------------------------------------
    if has_semaphore:
        st.divider()
        st.markdown("#### 🗄️ Dati in database per file ZIP")
        st.caption(
            "Eliminare un file ZIP dalla cartella non ne cancella i dati già caricati nello schema raw: "
            "al run successivo resterebbero in raw e verrebbero riproposti nelle tabelle _STG come NEW. "
            "Per ritirare i dati di un file usa il pulsante **Elimina dati**."
        )
        if "raw_source_msg" in st.session_state:
            st.success(f"✅ {st.session_state.pop('raw_source_msg')}")

        raw_sources, e = api_raw_sources()
        if e:
            st.warning(f"Impossibile leggere i dati in raw: {e}")
        elif not raw_sources:
            st.info("Nessun dato caricato in raw.")
        else:
            h1, h2, h3, h4, h5 = st.columns([3, 1, 2, 2, 1])
            h1.markdown("**File ZIP di origine**"); h2.markdown("**Righe raw**")
            h3.markdown("**Caricato il**");         h4.markdown("**File in cartella**")
            h5.markdown("**Elimina dati**")
            for src in raw_sources:
                c1, c2, c3, c4, c5 = st.columns([3, 1, 2, 2, 1])
                c1.write(src["source"])
                c2.write(src["rows"])
                c3.write((src["loaded_at"] or "—").replace("T", " ")[:19])
                c4.write("✅ Presente" if src["in_inbox"] else "⚠️ Non più presente")
                if c5.button("🗑️", key=f"del_raw_{src['source']}", help=f"Elimina dal database i dati di {src['source']}"):
                    confirm_delete_raw_source(src)

# ===========================================================================
# TAB 3 — STORICO RUN
# ===========================================================================
with tab_storico:

    st.subheader("Storico run da database")

    col_n, col_filter = st.columns([2, 2])
    n_runs     = col_n.slider("Numero di run da mostrare", 5, 50, 20, step=5)
    show_api   = col_filter.checkbox("Mostra anche run API interni", value=False,
                                     help="Mostra le righe con pipeline_name='/project/bruin' inserite da FastAPI")

    history, err = api_runs_history(limit=n_runs)

    if err:
        st.warning(f"Storico non disponibile: {err}")
    elif not history:
        st.info("Nessun run registrato nel database.")
    else:
        df = pd.DataFrame(history)

        # Filtro: nascondi righe FastAPI (pipeline_name = /project/bruin)
        # a meno che l'utente non voglia vederle
        if not show_api:
            df = df[df["pipeline_name"] != "/project/bruin"]

        if df.empty:
            st.info("Nessun run Bruin registrato. Attiva 'Mostra run API interni' per vedere tutti i record.")
        else:
            # KPI aggregati
            k1, k2, k3, k4 = st.columns(4)
            k1.metric("Run totali",   len(df))
            k2.metric("✅ Successi",  (df["status"] == "success").sum())
            k3.metric("❌ Falliti",   (df["status"].isin(["failed","done_with_errors"])).sum())
            try:
                df["_start"] = pd.to_datetime(df["started_at"])
                df["_end"]   = pd.to_datetime(df["finished_at"])
                df["_dur_s"] = (df["_end"] - df["_start"]).dt.total_seconds()
                avg_dur = df["_dur_s"].mean()
            except Exception:
                avg_dur = None
            k4.metric("⏱️ Durata media", f"{avg_dur:.0f}s" if avg_dur else "—")

            st.divider()

            display = df.copy()
            display["status"] = display["status"].map(
                lambda s: f"{STATUS_COLORS.get(s, '🟣')} {s}"
            )
            # Formatta date senza decimali
            for col in ["started_at", "finished_at"]:
                if col in display.columns:
                    display[col] = pd.to_datetime(display[col]).dt.strftime("%d/%m/%Y %H:%M:%S")
            display = display.drop(columns=[c for c in ["_start","_end","_dur_s"] if c in display.columns])
            display = display.rename(columns={
                "run_id":         "ID",
                "pipeline_name":  "Pipeline",
                "started_at":     "Avvio",
                "finished_at":    "Fine",
                "status":         "Stato",
                "records_loaded": "Record",
                "checks_run":     "Check totali",
                "checks_error":   "❌ Errori",
                "checks_warning": "⚠️ Warning",
                "notes":          "Note",
                "options":        "Opzioni",
            })
            st.dataframe(display, use_container_width=True, hide_index=True)

    # ── Elimina storico (solo Admin) ─────────────────────────────────────
    if is_admin():
        st.divider()
        st.caption("🔐 Zona Admin")
        if st.button("🗑️ Elimina tutto lo storico run", type="secondary", key="btn_del_runs"):
            if st.session_state.get("confirm_del_runs"):
                _, e = api_delete_all_runs()
                if e:
                    st.error(f"Errore: {e}")
                else:
                    st.toast("✅ Storico run eliminato.")
                st.session_state.pop("confirm_del_runs", None)
                st.rerun()
            else:
                st.session_state["confirm_del_runs"] = True
                st.warning("⚠️ Clicca di nuovo **Elimina tutto lo storico run** per confermare. Questa azione è irreversibile.")

# ===========================================================================
# TAB 4 — ANALISI LOG DA FILE
# ===========================================================================
with tab_log_file:

    st.subheader("Analisi log da file")
    st.caption(f"Cartella: `{LOGS_DIR}`")

    if not LOGS_DIR.exists():
        st.warning("⚠️ Cartella log non trovata. Verifica il volume Docker.")
        st.stop()

    log_files = sorted(
        [f for f in LOGS_DIR.glob("*mdg_migration_pipeline.log")],
        reverse=True,
    )

    if not log_files:
        st.info("Nessun file di log trovato. Avvia la pipeline Bruin almeno una volta.")
        st.stop()

    # Selezione file
    options = {format_log_label(f): f for f in log_files}
    col_sel, _ = st.columns([3, 3])
    with col_sel:
        selected_label = st.selectbox("Seleziona run", list(options.keys()), index=0)
    selected_file = options[selected_label]

    # Filtri
    col_f1, col_f2, col_f3 = st.columns(3)
    with col_f1:
        level_filter = st.multiselect(
            "Livello",
            options=["INFO", "WARNING", "ERROR", "PASS", "FAIL"],
            default=[],
            placeholder="Tutti i livelli",
        )
    with col_f2:
        asset_filter = st.text_input("Filtra per asset", placeholder="es. ck001, ingestion")
    with col_f3:
        text_filter  = st.text_input("Cerca nel testo",  placeholder="es. orfani, duplicati")

    # Lettura
    try:
        raw_text = selected_file.read_text(encoding="utf-8", errors="replace")
    except Exception as e:
        st.error(f"Errore lettura file: {e}")
        st.stop()

    lines = raw_text.splitlines()

    # Applica filtri
    filtered = []
    for line in lines:
        if level_filter and not any(lvl in line for lvl in level_filter):
            continue
        if asset_filter and asset_filter.lower() not in line.lower():
            continue
        if text_filter and text_filter.lower() not in line.lower():
            continue
        filtered.append(line)

    # KPI
    pass_count = sum(1 for l in lines if "PASS" in l and "assets" not in l.lower())
    fail_count = sum(1 for l in lines if "FAIL" in l and "assets" not in l.lower())
    warn_count = sum(1 for l in lines if "[WARNING]" in l or "[WARN]" in l)
    err_count  = sum(1 for l in lines if "[ERROR]" in l)

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Righe totali", len(lines))
    k2.metric("✅ PASS",      pass_count)
    k3.metric("❌ FAIL",      fail_count)
    k4.metric("🔴 ERROR",     err_count, help="Righe a livello ERROR, es. righe scartate in ingestione")
    k5.metric("⚠️ WARNING",   warn_count)

    st.divider()

    # Caption filtro
    label = f"Righe visualizzate: {len(filtered)}"
    if level_filter or asset_filter or text_filter:
        label += f" (filtrate da {len(lines)} totali)"
    st.caption(label)

    # Visualizzazione: ultime N righe (scelta dell'utente)
    col_n, _ = st.columns([1, 3])
    max_lines = col_n.selectbox(
        "Righe da mostrare",
        options=[2000, 5000, 10000, 20000, 0],
        index=1,
        format_func=lambda n: "Tutte" if n == 0 else f"Ultime {n:,}".replace(",", "."),
        key="log_max_lines",
        help="Con molte righe la pagina può diventare lenta: in alternativa usa i filtri.",
    )
    display_lines = filtered[-max_lines:] if max_lines and len(filtered) > max_lines else filtered
    if len(display_lines) < len(filtered):
        st.warning(f"Mostrate le ultime {len(display_lines)} righe su {len(filtered)}. "
                   "Aumenta il numero di righe o usa i filtri per restringere.")

    render_log_html(display_lines)

    # Download
    st.markdown("<br>", unsafe_allow_html=True)
    st.download_button(
        label="⬇️ Scarica log completo",
        data=raw_text.encode("utf-8"),
        file_name=selected_file.name,
        mime="text/plain",
    )

    # ── Elimina tutti i log (solo Admin) ─────────────────────────────────
    if is_admin():
        st.divider()
        st.caption("🔐 Zona Admin")
        if st.button("🗑️ Elimina tutti i file di log", type="secondary", key="btn_del_logs"):
            if st.session_state.get("confirm_del_logs"):
                deleted = errors = 0
                for lf in log_files:
                    try:
                        lf.unlink()
                        deleted += 1
                    except Exception:
                        errors += 1
                if errors:
                    st.error(f"Eliminati {deleted} file, errori su {errors}.")
                else:
                    st.toast(f"✅ {deleted} file di log eliminati.")
                st.session_state.pop("confirm_del_logs", None)
                st.rerun()
            else:
                st.session_state["confirm_del_logs"] = True
                st.warning("⚠️ Clicca di nuovo **Elimina tutti i file di log** per confermare. Questa azione è irreversibile.")
