"""
MDG Pipeline API — FastAPI
Endpoints per avvio, monitoraggio e log della pipeline Bruin.
"""

import asyncio
import contextvars
import json
import os
import re
import uuid
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from typing import Optional

import psycopg2
import psycopg2.extras
import psycopg2.extensions
from fastapi import FastAPI, BackgroundTasks, HTTPException, UploadFile, Request
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

# ---------------------------------------------------------------------------
# Configurazione
# ---------------------------------------------------------------------------

BRUIN_CONTAINER   = os.getenv("BRUIN_CONTAINER", "mdg_bruin")
BRUIN_PIPELINE    = os.getenv("BRUIN_PIPELINE", "/project/bruin")
# Avvio della pipeline per ambiente SAP nel container Bruin (connessione al DB dell'ambiente)
BRUIN_RUN_SCRIPT  = os.getenv("BRUIN_RUN_SCRIPT", "/project/bruin/run_env.sh")
# Ambienti SAP (sistema + mandante, es. DS4-200): registro in cfg.environments del database comune;
# ogni ambiente ha il suo database (<POSTGRES_DB>_<ambiente>) e le sue sottocartelle nel datalake.
# DEFAULT = database e cartelle di sempre (stessa regola di bruin/assets/mdg_env.py).
DEFAULT_ENV       = "DEFAULT"
ENV_SYSTEM_RE     = re.compile(r"^[A-Z0-9]{2,10}$")
ENV_CLIENT_RE     = re.compile(r"^\d{1,4}$")
ENV_ID_RE         = re.compile(r"^[A-Z0-9]{2,10}-\d{1,4}$")
# Ambiente della richiesta: intestazione HTTP X-MDG-Env (Streamlit la invia a ogni chiamata);
# senza intestazione DEFAULT. Database e cartelle degli endpoint seguono questo ambiente,
# salvo stato del servizio, log degli accessi (usr) e registro degli ambienti (database comune).
ENV_HEADER        = "X-MDG-Env"
REQUEST_ENV: contextvars.ContextVar[str] = contextvars.ContextVar("mdg_env", default="DEFAULT")


def env_path(root: Path, env: Optional[str] = None) -> Path:
    """Cartella del datalake per l'ambiente (della richiesta se env è None): root[/<ambiente>]."""
    env = env or REQUEST_ENV.get()
    return root if env == DEFAULT_ENV else root / env


def semaphore_path(env: Optional[str] = None) -> Path:
    """File semaforo DATASET_READY.txt nella cartella di ingresso dell'ambiente."""
    return env_path(Path(SEMAPHORE_PATH).parent, env) / Path(SEMAPHORE_PATH).name
SEMAPHORE_PATH    = os.getenv("SEMAPHORE_PATH", "/data/inbound/DATASET_READY.txt")
SAP_PATH          = Path(os.getenv("SAP_PATH", "/data/in_source_sap"))
OTHERS_PATH       = Path(os.getenv("OTHERS_PATH", "/data/in_source_others"))
# Modelli di importazione SAP (XLSX): comuni a tutti gli ambienti, nessuna sottocartella per ambiente
TEMPLATE_PATH     = Path(os.getenv("TEMPLATE_PATH", "/data/in_source_template"))
OUT_MDG_PATH      = Path(os.getenv("OUT_MDG_PATH", "/data/out_source_mdg"))
LOG_DIR           = Path(os.getenv("LOG_DIR", "/logs"))

# Mappa endpoint → (path, accetta_semaforo)
# Estendibile aggiungendo nuovi volumi senza modificare il codice Streamlit.
FOLDER_REGISTRY: dict[str, dict] = {
    "inbox":   {"path": lambda: env_path(Path(SEMAPHORE_PATH).parent), "label": "in_source_pprod",  "semaphore": True,  "readonly": False},
    "sap":     {"path": lambda: env_path(SAP_PATH),                    "label": "in_source_sap",     "semaphore": False, "readonly": False},
    "others":  {"path": lambda: env_path(OTHERS_PATH),                 "label": "in_source_others",  "semaphore": False, "readonly": False},
    "template": {"path": lambda: TEMPLATE_PATH,                         "label": "in_source_template", "semaphore": False, "readonly": False},
    "out_mdg": {"path": lambda: env_path(OUT_MDG_PATH),                "label": "out_source_mdg",    "semaphore": False, "readonly": False},
    # ZIP dell'estrazione ristretta (test), generati se stg.export_filter contiene codici
    "out_mdg_test": {"path": lambda: env_path(OUT_MDG_PATH) / "test",  "label": "out_source_mdg/test", "semaphore": False, "readonly": False},
    # File Excel per SAP (gruppo prodotti, dati di vendita clienti, fornitori conto lavoro)
    "out_mdg_excel": {"path": lambda: env_path(OUT_MDG_PATH) / "excel", "label": "out_source_mdg/excel",
                      "semaphore": False, "readonly": False},
    # Righe scartate dagli export (per tabella e per controllo)
    "out_mdg_discarded": {"path": lambda: env_path(OUT_MDG_PATH) / "discarded", "label": "out_source_mdg/discarded",
                          "semaphore": False, "readonly": False},
    # Riepiloghi: BP già in SAP, quadratura
    "out_mdg_report": {"path": lambda: env_path(OUT_MDG_PATH) / "report", "label": "out_source_mdg/report",
                       "semaphore": False, "readonly": False},
    # Backup dell'output dei run precedenti (ultimi 10)
    "out_mdg_backup": {"path": lambda: env_path(OUT_MDG_PATH) / "backup", "label": "out_source_mdg/backup",
                       "semaphore": False, "readonly": False},
}
LOG_DIR.mkdir(parents=True, exist_ok=True)

POSTGRES_HOST     = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT     = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB       = os.getenv("POSTGRES_DB", "mdg")
POSTGRES_USER     = os.getenv("POSTGRES_USER", "mdg_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")

# ---------------------------------------------------------------------------
# Stato in memoria (per v0 — in produzione usare Redis o DB)
# ---------------------------------------------------------------------------

class RunStatus(str, Enum):
    IDLE      = "idle"
    RUNNING   = "running"
    SUCCESS   = "success"
    FAILED    = "failed"

class PipelineState:
    def __init__(self):
        self.run_id:     Optional[str]      = None
        self.status:     RunStatus          = RunStatus.IDLE
        self.started_at: Optional[datetime] = None
        self.ended_at:   Optional[datetime] = None
        self.log_file:   Optional[Path]     = None
        self.exit_code:  Optional[int]      = None
        self.error_msg:  Optional[str]      = None
        self.env:        str                = DEFAULT_ENV

state = PipelineState()

# ---------------------------------------------------------------------------
# App FastAPI
# ---------------------------------------------------------------------------

app = FastAPI(
    title="MDG Pipeline API",
    description="API per la gestione della pipeline Bruin — Progetto MDG",
    version="0.1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],   # In produzione: restringere a Streamlit
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def mdg_env_middleware(request: Request, call_next):
    """Imposta l'ambiente della richiesta dall'intestazione X-MDG-Env (DEFAULT se assente)."""
    env = (request.headers.get(ENV_HEADER) or DEFAULT_ENV).strip().upper()
    if env != DEFAULT_ENV and not ENV_ID_RE.match(env):
        return JSONResponse(status_code=422, content={"detail": f"Ambiente non valido: {env}"})
    token = REQUEST_ENV.set(env)
    try:
        return await call_next(request)
    finally:
        REQUEST_ENV.reset(token)

# ---------------------------------------------------------------------------
# Modelli risposta
# ---------------------------------------------------------------------------

class RunResponse(BaseModel):
    run_id:     str
    status:     RunStatus
    started_at: datetime
    message:    str

class StatusResponse(BaseModel):
    run_id:     Optional[str]
    status:     RunStatus
    started_at: Optional[datetime]
    ended_at:   Optional[datetime]
    exit_code:  Optional[int]
    duration_s: Optional[float]
    error_msg:  Optional[str]
    env:        Optional[str] = None

class LogResponse(BaseModel):
    run_id:   Optional[str]
    log_file: Optional[str]
    lines:    list[str]

class HealthResponse(BaseModel):
    api:        str
    postgres:   str
    bruin:      str
    semaphore:  bool

# ---------------------------------------------------------------------------
# Funzioni helper
# ---------------------------------------------------------------------------

def check_semaphore(env: Optional[str] = None) -> bool:
    """Verifica se il file semaforo DATASET_READY.txt dell'ambiente esiste."""
    return semaphore_path(env).exists()

def get_db_connection(dbname: Optional[str] = None, common: bool = False):
    """
    Connessione al database dell'ambiente della richiesta (X-MDG-Env); con common=True al database
    comune (utenti, log accessi, registro ambienti); con dbname a quel database.
    """
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=dbname or (POSTGRES_DB if common else env_db_name(REQUEST_ENV.get())),
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        connect_timeout=3,
    )

def check_postgres() -> str:
    try:
        conn = get_db_connection(common=True)
        conn.close()
        return "ok"
    except Exception as e:
        return f"error: {e}"

def check_bruin_container() -> str:
    """
    Verifica lo stato del container Bruin interrogando il Docker socket
    direttamente via HTTP Unix socket — non richiede il binario 'docker'.
    """
    try:
        import http.client
        import json
        import socket

        class UnixSocketHTTPConnection(http.client.HTTPConnection):
            def connect(self):
                self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                self.sock.connect("/var/run/docker.sock")

        conn = UnixSocketHTTPConnection("localhost")
        conn.request("GET", f"/containers/{BRUIN_CONTAINER}/json")
        resp = conn.getresponse()
        if resp.status == 200:
            data = json.loads(resp.read())
            return data["State"]["Status"]   # "running", "exited", ecc.
        elif resp.status == 404:
            return "not found"
        return f"http {resp.status}"
    except Exception as e:
        return f"error: {e}"

def save_run_to_db(pipeline_name: str, status: str, started_at: datetime,
                   finished_at: Optional[datetime], notes: Optional[str] = None,
                   dbname: Optional[str] = None, env: str = DEFAULT_ENV):
    """
    Inserisce o aggiorna il record del run in stg.pipeline_runs.

    Struttura reale della tabella:
        run_id          serial PK (auto-increment — non gestiamo noi)
        pipeline_name   varchar(100)
        started_at      timestamp
        finished_at     timestamp
        status          varchar(30)
        records_loaded  integer      (NULL — non disponibile da FastAPI)
        checks_run      integer      (NULL — non disponibile da FastAPI)
        checks_error    integer      (NULL — non disponibile da FastAPI)
        checks_warning  integer      (NULL — non disponibile da FastAPI)
        notes           text
        mdg_env         ambiente SAP del run (DS4-200, ...; DEFAULT per l'ambiente predefinito)
    """
    try:
        conn = get_db_connection(dbname)   # database dell'ambiente del run
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO stg.pipeline_runs
                (pipeline_name, started_at, finished_at, status, notes, mdg_env)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (pipeline_name, started_at, finished_at, status, notes, env))
        conn.commit()
        cur.close()
        conn.close()
    except Exception:
        pass  # Non bloccare l'esecuzione in caso di errore DB

def cleanup_inbox(log_file: Path, env: str = DEFAULT_ENV) -> tuple[int, int]:
    """
    Cancella tutti i file nella cartella inbound dell'ambiente (eccetto il semaforo,
    già rimosso in precedenza). Le sottocartelle degli ambienti SAP (es. DS4-200) non
    vengono mai toccate. Restituisce (file_eliminati, errori).
    """
    inbound     = env_path(Path(SEMAPHORE_PATH).parent, env)
    eliminated  = 0
    errors      = 0

    for item in inbound.iterdir():
        try:
            if item.is_file():
                item.unlink()
                eliminated += 1
            elif item.is_dir() and ENV_ID_RE.match(item.name):
                continue        # cartella di un altro ambiente
            elif item.is_dir():
                import shutil
                shutil.rmtree(item)
                eliminated += 1
        except Exception:
            errors += 1

    with open(log_file, "a") as lf:
        lf.write(f"\n[CLEANUP] Inbox svuotata: {eliminated} elementi rimossi, {errors} errori.\n")

    return eliminated, errors


def save_run_request(full: bool, original_codes: bool, dbname: Optional[str] = None):
    """
    Opzioni del prossimo run in stg.pipeline_run_request (una riga): setup.pipeline_run_open le
    copia nel run in stg.pipeline_runs e cancella la richiesta.
    """
    conn = get_db_connection(dbname)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS stg")   # database di un ambiente nuovo
            cur.execute("""
                CREATE TABLE IF NOT EXISTS stg.pipeline_run_request (
                    id                 INTEGER   NOT NULL DEFAULT 1 PRIMARY KEY CHECK (id = 1),
                    opt_full           BOOLEAN   NOT NULL DEFAULT FALSE,
                    opt_original_codes BOOLEAN   NOT NULL DEFAULT FALSE,
                    requested_at       TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP
                )""")
            cur.execute("""
                INSERT INTO stg.pipeline_run_request (id, opt_full, opt_original_codes, requested_at)
                VALUES (1, %s, %s, LOCALTIMESTAMP)
                ON CONFLICT (id) DO UPDATE SET opt_full = EXCLUDED.opt_full,
                    opt_original_codes = EXCLUDED.opt_original_codes, requested_at = EXCLUDED.requested_at
            """, (full, original_codes))
    finally:
        conn.close()


async def execute_bruin_pipeline(run_id: str, log_file: Path, cleanup: bool = False,
                                 full: bool = False, original_codes: bool = False,
                                 env: str = DEFAULT_ENV):
    """
    Esegue 'bruin run' nel container mdg_bruin tramite 'docker exec'.
    Usa asyncio.create_subprocess_exec — genuinamente non bloccante,
    uvicorn rimane reattivo durante tutta l'esecuzione.

    Se cleanup=True e exit_code==0, svuota la cartella inbox al termine.
    """
    global state

    # run_env.sh: connessione al database dell'ambiente e MDG_ENV per gli asset (DEFAULT = run di sempre)
    cmd = ["docker", "exec", BRUIN_CONTAINER, "sh", BRUIN_RUN_SCRIPT, env]

    try:
        with open(log_file, "w") as lf:
            lf.write(f"[{datetime.now().isoformat()}] MDG Pipeline — Run ID: {run_id}\n")
            lf.write(f"[{datetime.now().isoformat()}] Cmd: {' '.join(cmd)}\n")
            lf.write(f"[{datetime.now().isoformat()}] Ambiente SAP: {env} (database {env_db_name(env)})\n")
            lf.write(f"[{datetime.now().isoformat()}] Cleanup inbox post-run: {'SI' if cleanup else 'NO'}\n")
            lf.write(f"[{datetime.now().isoformat()}] Estrazione full (oggetti già in SAP non esclusi): "
                     f"{'SI' if full else 'NO'}\n")
            lf.write(f"[{datetime.now().isoformat()}] Codice BP: "
                     f"{'originale (nessuna trascodifica)' if original_codes else 'SAP (trascodificato)'}\n")
            lf.write("-" * 60 + "\n")
            lf.flush()

        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )

        # Streaming riga per riga → log file in tempo reale
        with open(log_file, "a") as lf:
            async for line in process.stdout:
                lf.write(line.decode("utf-8", errors="replace"))
                lf.flush()

        await process.wait()

        state.exit_code = process.returncode
        state.ended_at  = datetime.now()
        state.status    = RunStatus.SUCCESS if process.returncode == 0 else RunStatus.FAILED
        if process.returncode != 0:
            state.error_msg = f"Bruin terminato con exit code {process.returncode}"

        # Rimuovi semaforo dopo il run
        try:
            semaphore_path(env).unlink(missing_ok=True)
        except Exception:
            pass

        # Cleanup inbox se richiesto e pipeline OK
        if cleanup and process.returncode == 0:
            await asyncio.to_thread(cleanup_inbox, log_file, env)

    except Exception as e:
        state.status    = RunStatus.FAILED
        state.ended_at  = datetime.now()
        state.exit_code = -1
        state.error_msg = str(e)
        with open(log_file, "a") as lf:
            lf.write(f"\n[ERRORE API] {e}\n")

    finally:
        notes = state.error_msg if state.error_msg else None
        save_run_to_db(
            pipeline_name=BRUIN_PIPELINE,
            status=state.status.value,
            started_at=state.started_at,
            finished_at=state.ended_at,
            notes=notes,
            dbname=env_db_name(env),
            env=env,
        )

# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


class AccessLogEntry(BaseModel):
    email:   str
    success: bool
    reason:  Optional[str] = None
    role:    Optional[str] = None


@app.post("/auth/access-log", tags=["Auth"], status_code=201)
def write_access_log(entry: AccessLogEntry):
    """
    Persiste un evento di login/logout nella tabella usr.access_log.
    Chiamato da mdg_auth.py ad ogni tentativo di accesso.
    """
    try:
        conn = get_db_connection(common=True)
        cur  = conn.cursor()
        cur.execute("""
            INSERT INTO usr.access_log (email, success, reason, role, logged_at)
            VALUES (%s, %s, %s, %s, NOW())
        """, (entry.email, entry.success, entry.reason, entry.role))
        conn.commit()
        cur.close()
        conn.close()
        return {"status": "ok"}
    except Exception as e:
        # Non sollevare eccezione: il log su stdout è già avvenuto in mdg_auth
        return {"status": "error", "detail": str(e)}


@app.get("/auth/access-log", tags=["Auth"])
def get_access_log(limit: int = 200, email: Optional[str] = None, success: Optional[bool] = None):
    """
    Restituisce il log degli accessi. Filtrabili per email e/o esito.
    Riservato agli admin (il controllo ruolo è fatto lato Streamlit).
    """
    try:
        conn = get_db_connection(common=True)
        cur  = conn.cursor()
        where_parts = []
        params      = []
        if email:
            where_parts.append("email ILIKE %s")
            params.append(f"%{email}%")
        if success is not None:
            where_parts.append("success = %s")
            params.append(success)
        where_clause = ("WHERE " + " AND ".join(where_parts)) if where_parts else ""
        params.append(limit)
        cur.execute(f"""
            SELECT id, email, success, reason, role, logged_at
            FROM usr.access_log
            {where_clause}
            ORDER BY logged_at DESC
            LIMIT %s
        """, tuple(params))
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return [
            {
                "id":        r[0],
                "email":     r[1],
                "success":   r[2],
                "reason":    r[3],
                "role":      r[4],
                "logged_at": r[5].isoformat() if r[5] else None,
            }
            for r in rows
        ]
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB: {e}")

@app.get("/health", response_model=HealthResponse, tags=["Sistema"])
def health():
    """Verifica lo stato di API, Postgres, container Bruin e file semaforo."""
    return HealthResponse(
        api="ok",
        postgres=check_postgres(),
        bruin=check_bruin_container(),
        semaphore=check_semaphore(),
    )


@app.post("/pipeline/run", response_model=RunResponse, tags=["Pipeline"])
async def run_pipeline(background_tasks: BackgroundTasks,
                       request: Request,
                       force: bool = False,
                       cleanup: bool = False,
                       full: bool = False,
                       original_codes: bool = False,
                       env: Optional[str] = None):
    """
    Avvia la pipeline Bruin.

    - `force=true`   — bypassa il controllo del file semaforo
    - `cleanup=true` — svuota la cartella inbox al termine se Bruin esce con successo (exit_code=0)
    - `full=true`    — estrazione "full": gli oggetti già presenti in SAP non sono esclusi
    - `original_codes=true` — BP con il codice del vecchio ERP (nessuna trascodifica nel codice SAP)
    - `env=DS4-200` — ambiente SAP (registrato e attivo in cfg.environments); se assente quello
      dell'intestazione X-MDG-Env; DEFAULT = database e cartelle di sempre. Obbligatorio: senza
      parametro né intestazione il run è rifiutato (prima partiva su DEFAULT senza avvisare)
    - Rifiuta se una pipeline è già in esecuzione
    """
    global state

    # Blocca un secondo run concorrente
    if state.status == RunStatus.RUNNING:
        raise HTTPException(
            status_code=409,
            detail=f"Pipeline già in esecuzione (run_id: {state.run_id}). Attendi il completamento."
        )

    if not (env or "").strip() and not (request.headers.get(ENV_HEADER) or "").strip():
        raise HTTPException(
            status_code=400,
            detail="Ambiente SAP non indicato: scegli l'ambiente (parametro env o intestazione X-MDG-Env)."
        )
    env = resolve_run_env(env or REQUEST_ENV.get())

    # Controlla il semaforo dell'ambiente (a meno che force=true)
    if not force and not check_semaphore(env):
        raise HTTPException(
            status_code=422,
            detail=f"File semaforo non trovato: {semaphore_path(env)}. "
                   f"Usa ?force=true per bypassare il controllo."
        )

    # Opzioni del run: lette da setup.pipeline_run_open all'apertura del run
    try:
        save_run_request(full, original_codes, env_db_name(env))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Opzioni del run non salvate: {e}")

    # Inizializza il nuovo run
    run_id   = str(uuid.uuid4())[:8]
    log_file = LOG_DIR / f"run_{run_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    state.run_id     = run_id
    state.status     = RunStatus.RUNNING
    state.started_at = datetime.now()
    state.ended_at   = None
    state.exit_code  = None
    state.error_msg  = None
    state.log_file   = log_file
    state.env        = env

    background_tasks.add_task(execute_bruin_pipeline, run_id, log_file, cleanup, full, original_codes, env)

    cleanup_msg = " (cleanup inbox attivo)" if cleanup else ""
    cleanup_msg += " (estrazione full)" if full else ""
    cleanup_msg += " (codice BP originale)" if original_codes else ""
    cleanup_msg += f" — ambiente {env}"
    return RunResponse(
        run_id=run_id,
        status=RunStatus.RUNNING,
        started_at=state.started_at,
        message=f"Pipeline avviata{cleanup_msg}. Usa /pipeline/status per monitorare il progresso.",
    )


@app.get("/pipeline/status", response_model=StatusResponse, tags=["Pipeline"])
def pipeline_status():
    """
    Restituisce lo stato corrente (o dell'ultimo run completato).
    """
    duration = None
    if state.started_at and state.ended_at:
        duration = (state.ended_at - state.started_at).total_seconds()
    elif state.started_at and state.status == RunStatus.RUNNING:
        duration = (datetime.now() - state.started_at).total_seconds()

    return StatusResponse(
        run_id=state.run_id,
        status=state.status,
        started_at=state.started_at,
        ended_at=state.ended_at,
        exit_code=state.exit_code,
        duration_s=duration,
        error_msg=state.error_msg,
        env=state.env,
    )


@app.get("/pipeline/logs", response_model=LogResponse, tags=["Pipeline"])
def pipeline_logs(tail: int = 100):
    """
    Restituisce le ultime N righe del log del run corrente o dell'ultimo run.

    - `tail`: numero di righe dalla fine (default 100, max consigliato 500)
    """
    if not state.log_file or not state.log_file.exists():
        return LogResponse(
            run_id=state.run_id,
            log_file=None,
            lines=["Nessun log disponibile per questo run."],
        )

    with open(state.log_file, "r", errors="replace") as f:
        all_lines = f.readlines()

    return LogResponse(
        run_id=state.run_id,
        log_file=str(state.log_file),
        lines=[l.rstrip("\n") for l in all_lines[-tail:]],
    )


RE_TOTAL_ASSETS = re.compile(r"with (\d+) assets")
RE_ASSET_EVENT  = re.compile(r"^\[(\d{2}:\d{2}:\d{2})\] (Running|Finished|Failed):\s+(\S+)")
RE_CHECK_ASSET  = re.compile(r"^stg\.ck(\d{3})_")


def check_descriptions(check_ids: list[str]) -> dict[str, str]:
    """Descrizioni dal catalogo controlli; vuoto se il DB non risponde."""
    if not check_ids:
        return {}
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT check_id, check_desc FROM stg.check_catalog WHERE check_id = ANY(%s)",
                        (check_ids,))
            rows = dict(cur.fetchall())
        conn.close()
        return rows
    except Exception:
        return {}


@app.get("/pipeline/progress", tags=["Pipeline"])
def pipeline_progress():
    """
    Avanzamento del run corrente (o dell'ultimo) ricavato dal log di Bruin:
    asset totali, completati, falliti e asset in esecuzione (con il check e da quanto girano).
    Disponibile solo per i run avviati dall'API.
    """
    result = {"run_id": state.run_id, "status": state.status, "total": None,
              "finished": 0, "failed": [], "running": []}
    if not state.log_file or not state.log_file.exists():
        return result

    running: dict[str, str] = {}
    with open(state.log_file, "r", errors="replace") as f:
        for line in f:
            if result["total"] is None:
                m = RE_TOTAL_ASSETS.search(line)
                if m:
                    result["total"] = int(m.group(1))
                    continue
            m = RE_ASSET_EVENT.match(line)
            if not m:
                continue
            ts, event, asset = m.groups()
            if event == "Running":
                running[asset] = ts
            else:
                running.pop(asset, None)
                if event == "Finished":
                    result["finished"] += 1
                else:
                    result["failed"].append(asset)

    # Durata dall'orario del log (stesso fuso orario del container Bruin)
    now = datetime.now()
    check_ids = {a: f"CK{m.group(1)}" for a in running if (m := RE_CHECK_ASSET.match(a))}
    descs = check_descriptions(list(check_ids.values()))
    for asset, ts in running.items():
        started = datetime.combine(now.date(), datetime.strptime(ts, "%H:%M:%S").time())
        elapsed = (now - started).total_seconds()
        if elapsed < 0:          # run a cavallo della mezzanotte
            elapsed += 86400
        check_id = check_ids.get(asset)
        result["running"].append({
            "asset":      asset,
            "check_id":   check_id,
            "check_desc": descs.get(check_id),
            "elapsed_s":  round(elapsed),
        })
    result["running"].sort(key=lambda r: -r["elapsed_s"])
    return result


# ---------------------------------------------------------------------------
# Ambienti SAP
# ---------------------------------------------------------------------------

def env_db_name(env: str) -> str:
    """Database dell'ambiente: POSTGRES_DB per DEFAULT, <POSTGRES_DB>_<ambiente> per gli altri (es. mdg_ds4_200)."""
    return POSTGRES_DB if env == DEFAULT_ENV else f"{POSTGRES_DB}_{env.lower().replace('-', '_')}"


def env_folders(env: str) -> list[Path]:
    """Cartelle del datalake dell'ambiente (ingresso ERP, tabelle SAP, altri file, output)."""
    roots = [Path(SEMAPHORE_PATH).parent, SAP_PATH, OTHERS_PATH, OUT_MDG_PATH]
    return roots if env == DEFAULT_ENV else [root / env for root in roots]


def ensure_env_registry(cur):
    cur.execute("CREATE SCHEMA IF NOT EXISTS cfg")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS cfg.environments (
            env_id      VARCHAR(20)  NOT NULL PRIMARY KEY,
            sap_system  VARCHAR(10)  NOT NULL,
            sap_client  VARCHAR(4)   NOT NULL,
            description TEXT,
            color       VARCHAR(20),
            active      BOOLEAN      NOT NULL DEFAULT TRUE,
            db_name     VARCHAR(63)  NOT NULL,
            created_at  TIMESTAMP    NOT NULL DEFAULT LOCALTIMESTAMP
        )""")
    # Data di riferimento degli ordini di vendita (DM25): posizioni con data cardine successiva
    # esportate senza i campi della data cardine (prd.export_ordini_vendita_zip); NULL = regola non applicata
    cur.execute("ALTER TABLE cfg.environments ADD COLUMN IF NOT EXISTS so_ref_date DATE")


def database_exists(dbname: str) -> bool:
    conn = get_db_connection(common=True)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (dbname,))
            return cur.fetchone() is not None
    finally:
        conn.close()


def resolve_run_env(env: str) -> str:
    """Ambiente del run in maiuscolo: DEFAULT, oppure un ambiente registrato, attivo e con il database."""
    env = (env or DEFAULT_ENV).strip().upper()
    if env == DEFAULT_ENV:
        return env
    if not ENV_ID_RE.match(env):
        raise HTTPException(status_code=422, detail=f"Ambiente non valido: {env} (atteso sistema-mandante, es. DS4-200)")
    conn = get_db_connection(common=True)
    try:
        with conn, conn.cursor() as cur:
            ensure_env_registry(cur)
            cur.execute("SELECT active FROM cfg.environments WHERE env_id = %s", (env,))
            row = cur.fetchone()
    finally:
        conn.close()
    if not row:
        raise HTTPException(status_code=404, detail=f"Ambiente {env} non registrato")
    if not row[0]:
        raise HTTPException(status_code=422, detail=f"Ambiente {env} disattivato")
    if not database_exists(env_db_name(env)):
        raise HTTPException(status_code=500, detail=f"Database {env_db_name(env)} dell'ambiente {env} non trovato")
    return env


class EnvironmentRequest(BaseModel):
    sap_system:  str
    sap_client:  str
    description: Optional[str] = None
    color:       Optional[str] = None
    # Ambiente da cui copiare il database (DEFAULT = database comune attuale) e cosa copiare:
    #   structure  schemi, tabelle, funzioni e catalogo controlli, senza dati
    #   staging    struttura + dati dello schema stg (correzioni _STG, elenchi, catalogo, cache VIES),
    #              senza esiti dei controlli e storico run
    #   all        copia completa (raw, ref, stg, prd, esiti e storico): migrazione dei dati attuali
    copy_from:   str = DEFAULT_ENV
    copy_data:   str = "structure"


POSTGRES_CONTAINER = os.getenv("POSTGRES_CONTAINER", "mdg_postgres")
# Schemi del solo database comune (utenti, registro ambienti): mai copiati negli ambienti
COMMON_SCHEMAS     = ["usr", "cfg"]
# Tabelle stg legate al singolo run: non copiate con copy_data = staging
STG_RUNTIME_TABLES = ["check_results", "pipeline_runs", "pipeline_run_request"]
COPY_MODES         = {"structure", "staging", "all"}


def _docker_exec(container: str, script: str, timeout: int = 3600) -> str:
    """Esegue uno script sh in un container (le credenziali restano quelle del container)."""
    import subprocess
    result = subprocess.run(["docker", "exec", container, "sh", "-c", script],
                            capture_output=True, text=True, timeout=timeout)
    if result.returncode != 0:
        raise RuntimeError((result.stderr or result.stdout or "").strip()[-1500:])
    return result.stdout


def copy_environment_db(src_db: str, dst_db: str, mode: str):
    """
    Copia il database src_db in dst_db (già creato e vuoto) con pg_dump | psql nel container
    PostgreSQL: funziona anche con i servizi collegati al database di origine.
    """
    excl = " ".join(f"-N {s}" for s in COMMON_SCHEMAS)
    pg = 'pg_dump -U "$POSTGRES_USER" --no-owner --no-privileges'
    restore = f'psql -U "$POSTGRES_USER" -d {dst_db} -v ON_ERROR_STOP=1 -q'
    _docker_exec(POSTGRES_CONTAINER, f"set -o pipefail 2>/dev/null; {pg} --schema-only {excl} -d {src_db} | {restore}")
    if mode == "staging":
        skip = " ".join(f"--exclude-table-data=stg.{t}" for t in STG_RUNTIME_TABLES)
        _docker_exec(POSTGRES_CONTAINER, f"set -o pipefail 2>/dev/null; {pg} --data-only -n stg {skip} "
                                         f"-T stg.pipeline_run_seq -d {src_db} | {restore}")
    elif mode == "all":
        _docker_exec(POSTGRES_CONTAINER, f"set -o pipefail 2>/dev/null; {pg} --data-only {excl} "
                                         f"--exclude-table-data=stg.pipeline_run_request -d {src_db} | {restore}")


def copy_check_states(src_env: str, dst_env: str):
    """Stato dei controlli (bruin/config/check_states[_<ambiente>].json): copiato se l'origine esiste."""
    name = lambda e: "check_states.json" if e == DEFAULT_ENV else f"check_states_{e}.json"
    src, dst = f"/project/bruin/config/{name(src_env)}", f"/project/bruin/config/{name(dst_env)}"
    _docker_exec(BRUIN_CONTAINER, f'[ ! -f "{src}" ] || [ -f "{dst}" ] || cp "{src}" "{dst}"', timeout=60)


class EnvironmentUpdate(BaseModel):
    description: Optional[str]  = None
    color:       Optional[str]  = None
    active:      Optional[bool] = None
    # Data di riferimento degli ordini di vendita, AAAA-MM-GG; "" la cancella
    so_ref_date: Optional[str]  = None


def _environment_rows(cur) -> list[dict]:
    cur.execute("""SELECT env_id, sap_system, sap_client, description, color, active, db_name, created_at,
                          so_ref_date
                   FROM cfg.environments ORDER BY sap_system, sap_client""")
    cols = [d[0] for d in cur.description]
    rows = []
    for r in cur.fetchall():
        row = dict(zip(cols, r))
        row["created_at"] = row["created_at"].isoformat() if row["created_at"] else None
        row["so_ref_date"] = row["so_ref_date"].isoformat() if row["so_ref_date"] else None
        row["folders"] = [str(p) for p in env_folders(row["env_id"])]
        rows.append(row)
    return rows


@app.get("/environments", tags=["Ambienti"])
def list_environments():
    """Ambienti SAP registrati (cfg.environments), con database e cartelle."""
    conn = get_db_connection(common=True)
    try:
        with conn, conn.cursor() as cur:
            ensure_env_registry(cur)
            return _environment_rows(cur)
    finally:
        conn.close()


@app.post("/environments", tags=["Ambienti"])
def create_environment(req: EnvironmentRequest):
    """
    Registra un ambiente SAP (sistema + mandante, es. DS4 + 200 -> DS4-200), crea il suo database
    copiandolo da un ambiente esistente (copy_from, copy_data: vedi EnvironmentRequest), le sue
    sottocartelle nel datalake e lo stato dei controlli. La pipeline richiede che tutte le tabelle
    esistano: per questo un ambiente nasce sempre almeno con la struttura di un altro.
    Se l'ambiente esiste già restituisce 409; se la copia fallisce database e registrazione
    vengono annullati.
    """
    system, client = req.sap_system.strip().upper(), req.sap_client.strip()
    if not ENV_SYSTEM_RE.match(system) or not ENV_CLIENT_RE.match(client):
        raise HTTPException(status_code=422, detail="Sistema (es. DS4) o mandante (es. 200) non validi")
    if req.copy_data not in COPY_MODES:
        raise HTTPException(status_code=422, detail=f"copy_data deve essere uno di {sorted(COPY_MODES)}")
    env = f"{system}-{client}"
    dbname = env_db_name(env)
    src_env = resolve_run_env(req.copy_from)      # DEFAULT o ambiente registrato, attivo, con database
    src_db = env_db_name(src_env)
    if database_exists(dbname):
        raise HTTPException(status_code=409, detail=f"Il database {dbname} esiste già")
    conn = get_db_connection(common=True)
    try:
        with conn, conn.cursor() as cur:
            ensure_env_registry(cur)
            cur.execute("SELECT 1 FROM cfg.environments WHERE env_id = %s", (env,))
            if cur.fetchone():
                raise HTTPException(status_code=409, detail=f"Ambiente {env} già registrato")
            cur.execute("""INSERT INTO cfg.environments (env_id, sap_system, sap_client, description, color, db_name)
                           VALUES (%s, %s, %s, %s, %s, %s)""",
                        (env, system, client, req.description, req.color, dbname))
    finally:
        conn.close()
    try:
        _set_database(dbname, create=True)          # CREATE DATABASE non può stare in una transazione
        copy_environment_db(src_db, dbname, req.copy_data)
        copy_check_states(src_env, env)
    except Exception as e:
        # Annulla: database e registrazione (le cartelle, se create, restano vuote e innocue)
        try:
            _set_database(dbname, create=False)
        finally:
            conn = get_db_connection(common=True)
            try:
                with conn, conn.cursor() as cur:
                    cur.execute("DELETE FROM cfg.environments WHERE env_id = %s", (env,))
            finally:
                conn.close()
        raise HTTPException(status_code=500, detail=f"Creazione dell'ambiente {env} annullata: {e}")
    for folder in env_folders(env):
        folder.mkdir(parents=True, exist_ok=True)
    return {"env_id": env, "db_name": dbname, "copied_from": src_env, "copy_data": req.copy_data,
            "folders": [str(p) for p in env_folders(env)],
            "message": f"Ambiente {env} creato da {src_env} ({req.copy_data}): database {dbname} e cartelle pronti"}


def _set_database(dbname: str, create: bool):
    """CREATE DATABASE (create=True) o DROP DATABASE IF EXISTS, fuori transazione."""
    conn = get_db_connection(common=True)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(f'CREATE DATABASE "{dbname}"' if create else f'DROP DATABASE IF EXISTS "{dbname}"')
    finally:
        conn.close()


@app.patch("/environments/{env_id}", tags=["Ambienti"])
def update_environment(env_id: str, req: EnvironmentUpdate):
    """
    Modifica descrizione, colore, stato (attivo/disattivato) o data di riferimento degli ordini di
    vendita (so_ref_date, AAAA-MM-GG; "" la cancella) di un ambiente. Nessuna cancellazione.
    """
    env = env_id.strip().upper()
    fields = {k: v for k, v in req.model_dump().items() if v is not None}
    if "so_ref_date" in fields:
        value = fields["so_ref_date"].strip()
        try:
            fields["so_ref_date"] = date.fromisoformat(value) if value else None
        except ValueError:
            raise HTTPException(status_code=422, detail=f"Data di riferimento non valida: {value} (attesa AAAA-MM-GG)")
    if not fields:
        raise HTTPException(status_code=422, detail="Nessun campo da modificare")
    conn = get_db_connection(common=True)
    try:
        with conn, conn.cursor() as cur:
            ensure_env_registry(cur)
            sets = ", ".join(f"{k} = %s" for k in fields)
            cur.execute(f"UPDATE cfg.environments SET {sets} WHERE env_id = %s", (*fields.values(), env))
            if cur.rowcount == 0:
                raise HTTPException(status_code=404, detail=f"Ambiente {env} non registrato")
            return {"env_id": env, "updated": sorted(fields)}
    finally:
        conn.close()


@app.get("/pipeline/runs", tags=["Pipeline"])
def pipeline_runs(limit: int = 20):
    """
    Recupera lo storico dei run da stg.pipeline_runs.
    """
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("""
            SELECT run_id, pipeline_name, started_at, finished_at,
                   status, records_loaded, checks_run, checks_error,
                   checks_warning, notes,
                   (to_jsonb(p) ->> 'opt_full')::boolean,
                   (to_jsonb(p) ->> 'opt_original_codes')::boolean
            FROM stg.pipeline_runs p
            ORDER BY started_at DESC
            LIMIT %s
        """, (limit,))
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return [
            {
                "run_id":          r[0],
                "pipeline_name":   r[1],
                "started_at":      r[2].isoformat() if r[2] else None,
                "finished_at":     r[3].isoformat() if r[3] else None,
                "status":          r[4],
                "records_loaded":  r[5],
                "checks_run":      r[6],
                "checks_error":    r[7],
                "checks_warning":  r[8],
                "notes":           r[9],
                "options":         ", ".join(filter(None, ["full" if r[10] else "",
                                                           "codice originale" if r[11] else ""])),
            }
            for r in rows
        ]
    except psycopg2.errors.UndefinedTable:
        return []   # tabella non ancora creata — pipeline mai lanciata    
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB: {e}")


@app.delete("/pipeline/runs", tags=["Pipeline"])
def delete_all_runs():
    """
    Elimina tutti i record da stg.pipeline_runs e stg.check_results.
    Operazione riservata agli amministratori — irreversibile.
    """
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        cur.execute("DELETE FROM stg.check_results")
        n_checks = cur.rowcount
        cur.execute("DELETE FROM stg.pipeline_runs")
        n_runs = cur.rowcount
        conn.commit()
        cur.close()
        conn.close()
        return {
            "message":        f"Storico eliminato: {n_runs} run, {n_checks} check result.",
            "runs_deleted":   n_runs,
            "checks_deleted": n_checks,
        }
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB: {e}")


@app.delete("/pipeline/semaphore", tags=["Pipeline"])
def delete_semaphore():
    """Rimuove manualmente il file semaforo (utile per reset/test)."""
    path = semaphore_path()
    if path.exists():
        path.unlink()
        return {"message": f"Semaforo rimosso: {path}"}
    return {"message": "Semaforo già assente."}



@app.post("/pipeline/semaphore", tags=["Pipeline"])
def create_semaphore():
    """Crea il file semaforo manualmente (utile per test senza ERP)."""
    path = semaphore_path()
    path.touch()
    return {"message": f"Semaforo creato: {path}"}


@app.get("/files/folders", tags=["File"])
def list_folders():
    """
    Restituisce la lista delle cartelle SFTP registrate con label e endpoint.
    Streamlit usa questo endpoint per popolare il selettore cartelle dinamicamente.
    """
    return [
        {
            "endpoint": key,
            "label":    cfg["label"],
            "semaphore": cfg["semaphore"],
            "readonly":  cfg.get("readonly", False),
            # Cartelle di uscita (output di MDG): in Streamlit separate da quelle di ingresso
            "direction": "out" if key.startswith("out_") else "in",
            "exists":   cfg["path"]().exists(),
        }
        for key, cfg in FOLDER_REGISTRY.items()
    ]


def _list_folder(endpoint: str) -> dict:
    """Helper generico: lista i file di una cartella dal registry (le sottocartelle non sono elencate)."""
    cfg = FOLDER_REGISTRY.get(endpoint)
    if not cfg:
        raise HTTPException(status_code=404, detail=f"Endpoint '{endpoint}' non registrato.")
    folder = cfg["path"]()
    if not folder.exists():
        raise HTTPException(status_code=404, detail=f"Cartella non trovata: {folder}")
    files = []
    for f in sorted(folder.iterdir(), key=lambda x: x.stat().st_mtime, reverse=True):
        if f.is_dir():
            continue
        stat = f.stat()
        files.append({
            "name":         f.name,
            "type":         "DIR" if f.is_dir() else f.suffix.lstrip(".").upper() or "FILE",
            "size_kb":      round(stat.st_size / 1024, 1),
            "modified_at":  datetime.fromtimestamp(stat.st_mtime).isoformat(),
            "is_semaphore": cfg["semaphore"] and f.name == Path(SEMAPHORE_PATH).name,
        })
    return {"path": str(folder), "count": len(files), "files": files}


def _delete_file(endpoint: str, filename: str):
    """Helper generico: elimina un singolo file."""
    cfg = FOLDER_REGISTRY.get(endpoint)
    if not cfg:
        raise HTTPException(status_code=404, detail=f"Endpoint '{endpoint}' non registrato.")
    folder = cfg["path"]()
    target = folder / filename
    if not target.resolve().is_relative_to(folder.resolve()):
        raise HTTPException(status_code=400, detail="Nome file non valido.")
    if not target.exists():
        raise HTTPException(status_code=404, detail=f"File non trovato: {filename}")
    target.unlink()
    return {"message": f"File eliminato: {filename}"}


def _delete_all_files(endpoint: str):
    """Helper generico: svuota una cartella (solo i file: le sottocartelle, es. out_source_mdg/backup, restano)."""
    cfg = FOLDER_REGISTRY.get(endpoint)
    if not cfg:
        raise HTTPException(status_code=404, detail=f"Endpoint '{endpoint}' non registrato.")
    folder = cfg["path"]()
    eliminated = errors = 0
    for item in folder.iterdir():
        if not item.is_file():
            continue
        try:
            item.unlink()
            eliminated += 1
        except Exception:
            errors += 1
    return {"message": f"Cartella svuotata: {eliminated} eliminati, {errors} errori."}


async def _upload_file(endpoint: str, file: UploadFile):
    """Helper generico: carica un file in una cartella."""
    cfg = FOLDER_REGISTRY.get(endpoint)
    if not cfg:
        raise HTTPException(status_code=404, detail=f"Endpoint '{endpoint}' non registrato.")
    folder = cfg["path"]()
    dest = folder / file.filename
    if not dest.resolve().is_relative_to(folder.resolve()):
        raise HTTPException(status_code=400, detail="Nome file non valido.")
    content = await file.read()
    dest.write_bytes(content)
    return {"message": f"File caricato: {file.filename}", "size_kb": round(len(content) / 1024, 1)}


# ── Endpoints per cartella inbox (in_source_pprod) ───────────────────────────

@app.get("/files/inbox", tags=["File"])
def list_inbox():
    """Lista i file nella cartella inbound (in_source_pprod)."""
    return _list_folder("inbox")

@app.delete("/files/inbox/{filename}", tags=["File"])
def delete_inbox_file(filename: str):
    return _delete_file("inbox", filename)

@app.delete("/files/inbox", tags=["File"])
def delete_all_inbox_files():
    return _delete_all_files("inbox")

@app.post("/files/inbox/upload", tags=["File"])
async def upload_inbox_file(file: UploadFile):
    return await _upload_file("inbox", file)


# ── Endpoints per cartella sap (in_source_sap) ───────────────────────────────

@app.get("/files/sap", tags=["File"])
def list_sap():
    """Lista i file nella cartella in_source_sap."""
    return _list_folder("sap")

@app.delete("/files/sap/{filename}", tags=["File"])
def delete_sap_file(filename: str):
    return _delete_file("sap", filename)

@app.delete("/files/sap", tags=["File"])
def delete_all_sap_files():
    return _delete_all_files("sap")

@app.post("/files/sap/upload", tags=["File"])
async def upload_sap_file(file: UploadFile):
    return await _upload_file("sap", file)


# ── Endpoints per cartella others (in_source_others) ─────────────────────────

@app.get("/files/others", tags=["File"])
def list_others():
    """Lista i file nella cartella in_source_others."""
    return _list_folder("others")

@app.delete("/files/others/{filename}", tags=["File"])
def delete_others_file(filename: str):
    return _delete_file("others", filename)

@app.delete("/files/others", tags=["File"])
def delete_all_others_files():
    return _delete_all_files("others")

@app.post("/files/others/upload", tags=["File"])
async def upload_others_file(file: UploadFile):
    return await _upload_file("others", file)


# ── Endpoints per cartella template (in_source_template) ─────────────────────
# Modelli di importazione SAP (es. Modello_ZPLT.xlsx), comuni a tutti gli ambienti

@app.get("/files/template", tags=["File"])
def list_template():
    """Lista i file nella cartella in_source_template."""
    return _list_optional_folder("template")

@app.delete("/files/template/{filename}", tags=["File"])
def delete_template_file(filename: str):
    return _delete_file("template", filename)

@app.delete("/files/template", tags=["File"])
def delete_all_template_files():
    return _delete_all_files("template")

@app.post("/files/template/upload", tags=["File"])
async def upload_template_file(file: UploadFile):
    return await _upload_file("template", file)


# ── Endpoint download generico ────────────────────────────────────────────────

@app.get("/files/{endpoint}/download/{filename}", tags=["File"])
async def download_file(endpoint: str, filename: str):
    """Scarica un singolo file dalla cartella specificata."""
    from fastapi.responses import FileResponse
    cfg = FOLDER_REGISTRY.get(endpoint)
    if not cfg:
        raise HTTPException(status_code=404, detail=f"Endpoint '{endpoint}' non registrato.")
    folder = cfg["path"]()
    target = folder / filename
    if not target.resolve().is_relative_to(folder.resolve()):
        raise HTTPException(status_code=400, detail="Nome file non valido.")
    if not target.exists() or not target.is_file():
        raise HTTPException(status_code=404, detail=f"File non trovato: {filename}")
    return FileResponse(
        path=str(target),
        filename=filename,
        media_type="application/octet-stream",
    )


# ── Endpoints per cartella out_mdg (out_source_mdg) — sola lettura ────────────

@app.get("/files/out_mdg", tags=["File"])
def list_out_mdg():
    """Lista i file nella cartella out_source_mdg (output pipeline)."""
    return _list_folder("out_mdg")

@app.delete("/files/out_mdg/{filename}", tags=["File"])
def delete_out_mdg_file(filename: str):
    return _delete_file("out_mdg", filename)

@app.delete("/files/out_mdg", tags=["File"])
def delete_all_out_mdg_files():
    return _delete_all_files("out_mdg")

# ── Endpoints per cartella out_mdg_test (out_source_mdg/test) — estrazione ristretta ──

@app.get("/files/out_mdg_test", tags=["File"])
def list_out_mdg_test():
    """Lista gli ZIP dell'estrazione ristretta (test). Cartella vuota se non ancora creata."""
    if not (OUT_MDG_PATH / "test").exists():
        return {"path": str(OUT_MDG_PATH / "test"), "count": 0, "files": []}
    return _list_folder("out_mdg_test")

@app.delete("/files/out_mdg_test/{filename}", tags=["File"])
def delete_out_mdg_test_file(filename: str):
    return _delete_file("out_mdg_test", filename)

@app.delete("/files/out_mdg_test", tags=["File"])
def delete_all_out_mdg_test_files():
    return _delete_all_files("out_mdg_test")

# ── Endpoints per le sottocartelle discarded e report di out_source_mdg ──

def _list_optional_folder(endpoint: str) -> dict:
    """Come _list_folder, ma cartella vuota se non ancora creata dalla pipeline."""
    folder = FOLDER_REGISTRY[endpoint]["path"]()
    if not folder.exists():
        return {"path": str(folder), "count": 0, "files": []}
    return _list_folder(endpoint)

@app.get("/files/out_mdg_excel", tags=["File"])
def list_out_mdg_excel():
    """Lista i file Excel per SAP (out_source_mdg/excel)."""
    return _list_optional_folder("out_mdg_excel")

@app.delete("/files/out_mdg_excel/{filename}", tags=["File"])
def delete_out_mdg_excel_file(filename: str):
    return _delete_file("out_mdg_excel", filename)

@app.delete("/files/out_mdg_excel", tags=["File"])
def delete_all_out_mdg_excel_files():
    return _delete_all_files("out_mdg_excel")

@app.get("/files/out_mdg_discarded", tags=["File"])
def list_out_mdg_discarded():
    """Lista i file di scarto (out_source_mdg/discarded)."""
    return _list_optional_folder("out_mdg_discarded")

@app.delete("/files/out_mdg_discarded/{filename}", tags=["File"])
def delete_out_mdg_discarded_file(filename: str):
    return _delete_file("out_mdg_discarded", filename)

@app.delete("/files/out_mdg_discarded", tags=["File"])
def delete_all_out_mdg_discarded_files():
    return _delete_all_files("out_mdg_discarded")

@app.get("/files/out_mdg_report", tags=["File"])
def list_out_mdg_report():
    """Lista i riepiloghi (out_source_mdg/report)."""
    return _list_optional_folder("out_mdg_report")

@app.delete("/files/out_mdg_report/{filename}", tags=["File"])
def delete_out_mdg_report_file(filename: str):
    return _delete_file("out_mdg_report", filename)

@app.delete("/files/out_mdg_report", tags=["File"])
def delete_all_out_mdg_report_files():
    return _delete_all_files("out_mdg_report")

@app.get("/files/out_mdg_backup", tags=["File"])
def list_out_mdg_backup():
    """Lista i backup dell'output dei run precedenti (out_source_mdg/backup)."""
    return _list_optional_folder("out_mdg_backup")

@app.delete("/files/out_mdg_backup/{filename}", tags=["File"])
def delete_out_mdg_backup_file(filename: str):
    return _delete_file("out_mdg_backup", filename)

@app.delete("/files/out_mdg_backup", tags=["File"])
def delete_all_out_mdg_backup_files():
    return _delete_all_files("out_mdg_backup")

# ---------------------------------------------------------------------------
# Endpoints DB — Gestione tabelle PostgreSQL
# ---------------------------------------------------------------------------

# Schemi consentiti: whitelist esplicita per prevenire injection
DB_ALLOWED_SCHEMAS = {"raw", "ref", "stg", "prd"}

# Tabelle di sistema che non possono mai essere eliminate
DB_PROTECTED_TABLES = {
    "stg": {"pipeline_runs"},
    "usr": {"access_log"},
}


class TableInfo(BaseModel):
    name:      str
    row_count: Optional[int]
    size:      str


class TablesResponse(BaseModel):
    schema_name: str
    tables:      list[TableInfo]


@app.get("/db/tables", response_model=TablesResponse, tags=["Database"])
def list_tables(schema: str = "raw"):
    """
    Restituisce le tabelle presenti in uno schema PostgreSQL con
    numero di righe e dimensione su disco.

    - `schema`: uno tra raw | ref | stg | prd
    """
    if schema not in DB_ALLOWED_SCHEMAS:
        raise HTTPException(
            status_code=400,
            detail=f"Schema '{schema}' non consentito. Valori ammessi: {sorted(DB_ALLOWED_SCHEMAS)}",
        )
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        cur.execute("""
            SELECT
                t.tablename                                                    AS name,
                pg_size_pretty(
                    pg_total_relation_size(
                        quote_ident(t.schemaname) || '.' || quote_ident(t.tablename)
                    )
                )                                                              AS size,
                s.n_live_tup                                                   AS row_count
            FROM pg_tables t
            LEFT JOIN pg_stat_user_tables s
                   ON s.schemaname = t.schemaname
                  AND s.relname    = t.tablename
            WHERE t.schemaname = %s
            ORDER BY t.tablename
        """, (schema,))
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return TablesResponse(
            schema_name=schema,
            tables=[
                TableInfo(
                    name=r[0],
                    size=r[1] or "—",
                    row_count=int(r[2]) if r[2] is not None else None,
                )
                for r in rows
            ],
        )
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB: {e}")


@app.delete("/db/tables/{schema}", tags=["Database"])
def drop_table(schema: str, table: str):
    """
    Esegue DROP TABLE su una tabella specifica.

    Protezioni:
    - Schema deve essere in whitelist (raw | ref | stg | prd)
    - La tabella deve esistere nello schema indicato (verifica su pg_tables)
    - Alcune tabelle di sistema sono protette e non eliminabili
    - Operazione riservata agli amministratori (controllo ruolo lato Streamlit)
    """
    # Whitelist schema
    if schema not in DB_ALLOWED_SCHEMAS:
        raise HTTPException(
            status_code=400,
            detail=f"Schema '{schema}' non consentito. Valori ammessi: {sorted(DB_ALLOWED_SCHEMAS)}",
        )

    # Tabelle protette
    protected = DB_PROTECTED_TABLES.get(schema, set())
    if table in protected:
        raise HTTPException(
            status_code=403,
            detail=f"La tabella '{schema}.{table}' è protetta e non può essere eliminata.",
        )

    try:
        conn = get_db_connection()
        cur  = conn.cursor()

        # Verifica esistenza — usa parametro per sicurezza
        cur.execute(
            "SELECT 1 FROM pg_tables WHERE schemaname = %s AND tablename = %s",
            (schema, table),
        )
        if cur.fetchone() is None:
            cur.close()
            conn.close()
            raise HTTPException(
                status_code=404,
                detail=f"Tabella '{schema}.{table}' non trovata.",
            )

        # DROP TABLE — schema e table sono già validati, usiamo quote_ident
        # per gestire nomi con caratteri speciali senza rischio di injection
        cur.execute(
            f"DROP TABLE {psycopg2.extensions.quote_ident(schema, cur)}"
            f".{psycopg2.extensions.quote_ident(table, cur)}"
        )
        conn.commit()
        cur.close()
        conn.close()
        return {"dropped": f"{schema}.{table}", "message": f"Tabella '{schema}.{table}' eliminata con successo."}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante il DROP: {e}")


@app.post("/db/tables/{schema}/truncate", tags=["Database"])
def truncate_table(schema: str, table: str):
    """
    Esegue TRUNCATE TABLE su una tabella specifica (svuota i dati, mantiene la struttura).

    Protezioni:
    - Schema deve essere in whitelist (raw | ref | stg | prd)
    - La tabella deve esistere nello schema indicato
    - Alcune tabelle di sistema sono protette e non svuotabili
    - Operazione riservata agli amministratori (controllo ruolo lato Streamlit)
    """
    if schema not in DB_ALLOWED_SCHEMAS:
        raise HTTPException(
            status_code=400,
            detail=f"Schema '{schema}' non consentito. Valori ammessi: {sorted(DB_ALLOWED_SCHEMAS)}",
        )

    protected = DB_PROTECTED_TABLES.get(schema, set())
    if table in protected:
        raise HTTPException(
            status_code=403,
            detail=f"La tabella '{schema}.{table}' è protetta e non può essere svuotata.",
        )

    try:
        conn = get_db_connection()
        cur  = conn.cursor()

        cur.execute(
            "SELECT 1 FROM pg_tables WHERE schemaname = %s AND tablename = %s",
            (schema, table),
        )
        if cur.fetchone() is None:
            cur.close()
            conn.close()
            raise HTTPException(
                status_code=404,
                detail=f"Tabella '{schema}.{table}' non trovata.",
            )

        cur.execute(
            f"TRUNCATE TABLE {psycopg2.extensions.quote_ident(schema, cur)}"
            f".{psycopg2.extensions.quote_ident(table, cur)}"
        )
        conn.commit()
        cur.close()
        conn.close()
        return {"truncated": f"{schema}.{table}", "message": f"Tabella '{schema}.{table}' svuotata con successo."}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante il TRUNCATE: {e}")


@app.post("/db/schema/{schema}/truncate", tags=["Database"])
def truncate_schema(schema: str):
    """
    Esegue TRUNCATE CASCADE su tutte le tabelle di uno schema (escluse le tabelle protette).

    Protezioni:
    - Schema deve essere in whitelist (raw | ref | stg | prd)
    - Le tabelle di sistema protette vengono saltate automaticamente
    - Operazione riservata agli amministratori (controllo ruolo lato Streamlit)
    """
    if schema not in DB_ALLOWED_SCHEMAS:
        raise HTTPException(
            status_code=400,
            detail=f"Schema '{schema}' non consentito. Valori ammessi: {sorted(DB_ALLOWED_SCHEMAS)}",
        )

    protected = DB_PROTECTED_TABLES.get(schema, set())

    try:
        conn = get_db_connection()
        cur  = conn.cursor()

        cur.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = %s ORDER BY tablename",
            (schema,),
        )
        all_tables = [r[0] for r in cur.fetchall()]
        tables_to_truncate = [t for t in all_tables if t not in protected]

        truncated = []
        errors    = []
        for table in tables_to_truncate:
            try:
                cur.execute(
                    f"TRUNCATE TABLE {psycopg2.extensions.quote_ident(schema, cur)}"
                    f".{psycopg2.extensions.quote_ident(table, cur)} CASCADE"
                )
                truncated.append(table)
            except Exception as e:
                conn.rollback()
                errors.append(f"{table}: {e}")

        conn.commit()
        cur.close()
        conn.close()
        return {
            "schema":    schema,
            "truncated": truncated,
            "skipped":   list(protected),
            "errors":    errors,
            "message":   f"{len(truncated)} tabelle svuotate, {len(errors)} errori.",
        }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante il TRUNCATE SCHEMA: {e}")


# ---------------------------------------------------------------------------
# Endpoints DB — Dati raw per file ZIP di origine (_source)
# ---------------------------------------------------------------------------
# I dati di uno ZIP restano in raw anche dopo la cancellazione del file dalla
# inbox (voluto: l'opzione "Svuota inbox post-run" rimuove gli ZIP già caricati).
# Questi endpoint permettono di ritirare esplicitamente i dati di uno ZIP.

def _raw_tables_with_source(cur) -> list[str]:
    cur.execute("""
        SELECT table_name FROM information_schema.columns
        WHERE table_schema = 'raw' AND column_name = '_source'
        ORDER BY table_name
    """)
    return [r[0] for r in cur.fetchall()]


# ── Elenchi di codici cliente per gli export ─────────────────────────────────
#   stg.export_filter      — estrazione ristretta (test): solo questi clienti in out_source_mdg/test
#   stg.export_exclude_add — clienti con dati aggiuntivi (interlocutori, credito) già caricati in SAP:
#                            esclusi dagli ZIP DM06-03b e DM06-07a
#   stg.export_exclude_fornitori_cli — clienti estesi a fornitori (DM06-05a) già caricati in SAP
#                            (REF_KUNNR o LIFNR): esclusi dallo ZIP DM06-05a
#   stg.export_filter_ordini — estrazione ristretta (test) degli ordini di acquisto: numeri d'ordine
#                            (EBELN) del DM27 da esportare in out_source_mdg/test
CODE_LIST_TABLES = {"export_filter", "export_filter_ordini", "export_exclude_add", "export_exclude_fornitori_cli"}


class ExportFilterRequest(BaseModel):
    kunnr: list[str]


def _code_list_ddl(table: str) -> str:
    return f"""
        CREATE TABLE IF NOT EXISTS stg.{table} (
            kunnr      VARCHAR(20) NOT NULL,
            created_at TIMESTAMP   NOT NULL DEFAULT NOW(),
            CONSTRAINT pk_{table} PRIMARY KEY (kunnr)
        )
    """


def _get_code_list(table: str) -> dict:
    assert table in CODE_LIST_TABLES
    try:
        conn = get_db_connection()
        with conn, conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS stg")
            cur.execute(_code_list_ddl(table))
            cur.execute(f"SELECT kunnr FROM stg.{table} ORDER BY kunnr")
            codes = [r[0] for r in cur.fetchall()]
        conn.close()
        return {"kunnr": codes}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante la lettura di stg.{table}: {e}")


def _set_code_list(table: str, kunnr: list[str]) -> dict:
    assert table in CODE_LIST_TABLES
    codes = sorted({c.strip() for c in kunnr if c and c.strip()})
    try:
        conn = get_db_connection()
        with conn, conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS stg")
            cur.execute(_code_list_ddl(table))
            cur.execute(f"DELETE FROM stg.{table}")
            if codes:
                psycopg2.extras.execute_values(cur, f"INSERT INTO stg.{table} (kunnr) VALUES %s", [(c,) for c in codes])
        conn.close()
        return {"kunnr": codes}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante il salvataggio di stg.{table}: {e}")


@app.get("/db/export-filter", tags=["Database"])
def get_export_filter():
    """Codici cliente dell'estrazione ristretta (vuoto = nessun filtro)."""
    return _get_code_list("export_filter")


@app.put("/db/export-filter", tags=["Database"])
def set_export_filter(req: ExportFilterRequest):
    """Sostituisce l'elenco dei codici cliente dell'estrazione ristretta (lista vuota = filtro disattivato)."""
    return _set_code_list("export_filter", req.kunnr)


@app.get("/db/export-filter-ordini", tags=["Database"])
def get_export_filter_ordini():
    """Numeri d'ordine (EBELN) dell'estrazione ristretta degli ordini di acquisto (vuoto = nessun filtro)."""
    return _get_code_list("export_filter_ordini")


@app.put("/db/export-filter-ordini", tags=["Database"])
def set_export_filter_ordini(req: ExportFilterRequest):
    """Sostituisce l'elenco dei numeri d'ordine dell'estrazione ristretta (lista vuota = filtro disattivato)."""
    return _set_code_list("export_filter_ordini", req.kunnr)


@app.get("/db/export-exclude-add", tags=["Database"])
def get_export_exclude_add():
    """Clienti con interlocutori e dati di credito già caricati in SAP (esclusi dagli ZIP 03b e 07a)."""
    return _get_code_list("export_exclude_add")


@app.put("/db/export-exclude-add", tags=["Database"])
def set_export_exclude_add(req: ExportFilterRequest):
    """Sostituisce l'elenco dei clienti con dati aggiuntivi già caricati (lista vuota = nessuna esclusione)."""
    return _set_code_list("export_exclude_add", req.kunnr)


@app.get("/db/export-exclude-fornitori-cli", tags=["Database"])
def get_export_exclude_fornitori_cli():
    """Clienti estesi a fornitori (DM06-05a) già caricati in SAP (esclusi dallo ZIP 05a)."""
    return _get_code_list("export_exclude_fornitori_cli")


@app.put("/db/export-exclude-fornitori-cli", tags=["Database"])
def set_export_exclude_fornitori_cli(req: ExportFilterRequest):
    """Sostituisce l'elenco dei fornitori 05a già caricati (lista vuota = nessuna esclusione)."""
    return _set_code_list("export_exclude_fornitori_cli", req.kunnr)


@app.get("/db/raw/sources", tags=["Database"])
def list_raw_sources():
    """Elenca i file ZIP presenti in raw (_source) con le righe per tabella."""
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        sources: dict[str, dict] = {}
        for table in _raw_tables_with_source(cur):
            cur.execute(
                f'SELECT "_source", COUNT(*), MAX("_loaded_at") FROM raw.'
                f'{psycopg2.extensions.quote_ident(table, cur)} GROUP BY 1'
            )
            for source, n, loaded_at in cur.fetchall():
                if source is None:
                    continue
                s = sources.setdefault(source, {"source": source, "rows": 0, "tables": [], "loaded_at": None})
                s["rows"] += n
                s["tables"].append({"table": table, "rows": n})
                if loaded_at and (s["loaded_at"] is None or loaded_at > s["loaded_at"]):
                    s["loaded_at"] = loaded_at
        cur.close()
        conn.close()
        inbox = env_path(Path(SEMAPHORE_PATH).parent)
        result = []
        for s in sorted(sources.values(), key=lambda x: x["source"]):
            s["in_inbox"]  = (inbox / s["source"]).exists()
            s["loaded_at"] = s["loaded_at"].isoformat() if s["loaded_at"] else None
            result.append(s)
        return {"sources": result}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante la lettura delle sorgenti raw: {e}")


@app.get("/db/ref/tables", tags=["Database"])
def list_ref_tables():
    """
    Tabelle SAP dello schema ref dell'ambiente: righe, data dell'ultimo caricamento e presenza
    del file XLSX in in_source_sap. Senza il file la pipeline non ricarica la tabella e usa
    i dati dell'ultimo caricamento (ingest_xlsx_to_ref).
    """
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        cur.execute("""
            SELECT t.table_name,
                   bool_or(c.column_name = '_loaded_at'),
                   bool_or(c.column_name = '_source')
            FROM information_schema.tables t
            JOIN information_schema.columns c
              ON c.table_schema = t.table_schema AND c.table_name = t.table_name
            WHERE t.table_schema = 'ref' AND t.table_type = 'BASE TABLE'
            GROUP BY 1 ORDER BY 1
        """)
        tables = cur.fetchall()
        sap_dir = env_path(SAP_PATH)
        files = ({p.stem: p.name for p in sap_dir.iterdir()
                  if p.is_file() and p.suffix.lower() in (".xlsx", ".xls")}
                 if sap_dir.is_dir() else {})
        result = []
        for table, has_loaded, has_source in tables:
            qt = psycopg2.extensions.quote_ident(table, cur)
            loaded_expr = 'MAX("_loaded_at")' if has_loaded else "NULL"
            source_expr = 'MAX("_source")' if has_source else "NULL"
            cur.execute(f"SELECT COUNT(*), {loaded_expr}, {source_expr} FROM ref.{qt}")
            rows, loaded_at, source = cur.fetchone()
            result.append({
                "table":     table,
                "rows":      rows,
                "loaded_at": loaded_at.isoformat() if loaded_at else None,
                "source":    source,
                "file":      files.get(table),
            })
        cur.close()
        conn.close()
        return {"folder": str(sap_dir), "tables": result,
                "files_without_table": sorted(set(files) - {t[0] for t in tables})}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante la lettura delle tabelle ref: {e}")


@app.delete("/db/raw/sources/{source}", tags=["Database"])
def delete_raw_source(source: str):
    """
    Elimina da tutte le tabelle raw le righe con _source = {source} e, nelle tabelle
    stg alimentate da detect_new_records, i record ancora in stato NEW la cui chiave
    non esiste più nella tabella raw di origine. Tutto in un'unica transazione.
    Le tabelle prd vengono ricostruite dalla pipeline al run successivo.
    """
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        qi   = lambda name: psycopg2.extensions.quote_ident(name, cur)

        deleted_raw = []
        for table in _raw_tables_with_source(cur):
            cur.execute(f'DELETE FROM raw.{qi(table)} WHERE "_source" = %s', (source,))
            if cur.rowcount:
                deleted_raw.append({"table": table, "rows": cur.rowcount})
        if not deleted_raw:
            conn.rollback()
            cur.close()
            conn.close()
            raise HTTPException(status_code=404, detail=f"Nessun dato in raw con _source = '{source}'.")

        # Record NEW in stg (inseriti da detect_new_records con _source = 'raw.<tabella>')
        # rimasti senza corrispondenza in raw
        cur.execute("""
            SELECT c.table_name FROM information_schema.columns c
            WHERE c.table_schema = 'stg' AND c.column_name = '_status'
              AND EXISTS (SELECT 1 FROM information_schema.columns s
                          WHERE s.table_schema = 'stg' AND s.table_name = c.table_name
                            AND s.column_name = '_source')
            ORDER BY 1
        """)
        deleted_stg = []
        for stg_table in [r[0] for r in cur.fetchall()]:
            cur.execute(
                f'SELECT DISTINCT "_source" FROM stg.{qi(stg_table)} '
                f"WHERE \"_status\" = 'NEW' AND \"_source\" LIKE 'raw.%%'"
            )
            for (stg_source,) in cur.fetchall():
                raw_table = stg_source.split(".", 1)[1]
                cur.execute(
                    "SELECT 1 FROM pg_tables WHERE schemaname = 'raw' AND tablename = %s",
                    (raw_table,),
                )
                if cur.fetchone() is None:
                    continue
                cur.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = 'stg' AND table_name = %s ORDER BY ordinal_position",
                    (stg_table,),
                )
                # Colonne chiave: stesso criterio di detect_new_records ("(k" nel nome)
                key_cols = [c for (c,) in cur.fetchall() if re.search(r"\(.*?k.*?\)", c)]
                if not key_cols:
                    continue
                match = " AND ".join(f"r.{qi(k)} = s.{qi(k)}" for k in key_cols)
                cur.execute(
                    f'DELETE FROM stg.{qi(stg_table)} s '
                    f"WHERE s.\"_status\" = 'NEW' AND s.\"_source\" = %s "
                    f"AND NOT EXISTS (SELECT 1 FROM raw.{qi(raw_table)} r WHERE {match})",
                    (stg_source,),
                )
                if cur.rowcount:
                    deleted_stg.append({"table": stg_table, "rows": cur.rowcount})

        conn.commit()
        cur.close()
        conn.close()
        n_raw = sum(d["rows"] for d in deleted_raw)
        n_stg = sum(d["rows"] for d in deleted_stg)
        return {
            "source":      source,
            "deleted_raw": deleted_raw,
            "deleted_stg": deleted_stg,
            "message":     f"Eliminate {n_raw} righe da raw e {n_stg} record NEW da stg.",
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante l'eliminazione dei dati di '{source}': {e}")



# ---------------------------------------------------------------------------
# Endpoints DB — Lettura e scrittura tabelle (Edit Tables)
# ---------------------------------------------------------------------------

# Schemi di sistema esclusi dalla navigazione
DB_EXCLUDED_SCHEMAS = {"pg_catalog", "information_schema", "pg_toast"}

# Tabelle di sistema escluse dalla navigazione per schema
DB_SYSTEM_TABLES = {"check_results", "check_catalog", "pipeline_runs", "check_states"}


@app.get("/db/schemas", tags=["Database"])
def list_schemas():
    """
    Restituisce tutti gli schemi utente (esclusi schemi di sistema PostgreSQL).
    """
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        cur.execute("""
            SELECT schema_name FROM information_schema.schemata
            WHERE schema_name NOT IN %s
              AND schema_name NOT LIKE 'pg_%%'
            ORDER BY schema_name
        """, (tuple(DB_EXCLUDED_SCHEMAS),))
        schemas = [r[0] for r in cur.fetchall()]
        cur.close()
        conn.close()
        return {"schemas": schemas}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB: {e}")


@app.get("/db/schema/{schema}/tables", tags=["Database"])
def list_schema_tables(schema: str, exclude_system: bool = True):
    """
    Restituisce le tabelle di uno schema, opzionalmente escludendo
    le tabelle di sistema MDG (pipeline_runs, check_results, ecc.).
    """
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        cur.execute("""
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = %s AND table_type = 'BASE TABLE'
            ORDER BY table_name
        """, (schema,))
        tables = [r[0] for r in cur.fetchall()]
        cur.close()
        conn.close()
        if exclude_system and schema == "stg":
            tables = [t for t in tables if t not in DB_SYSTEM_TABLES]
        return {"schema": schema, "tables": tables}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB: {e}")


@app.get("/db/schema/{schema}/tables/columns", tags=["Database"])
def list_table_columns(schema: str, table: str):
    """
    Restituisce le colonne di una tabella nell'ordine di definizione.
    """
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        cur.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
        """, (schema, table))
        cols = [r[0] for r in cur.fetchall()]
        cur.close()
        conn.close()
        if not cols:
            raise HTTPException(status_code=404, detail=f"Tabella '{schema}.{table}' non trovata o senza colonne.")
        return {"schema": schema, "table": table, "columns": cols}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB: {e}")


@app.get("/db/schema/{schema}/tables/rows", tags=["Database"])
def get_table_rows(schema: str, table: str,
                   status_filter: Optional[str] = None,
                   search: Optional[str] = None):
    """
    Restituisce le righe di una tabella con filtri opzionali.

    - `status_filter`: filtra per colonna _status (NEW | EXISTS | DELETED)
    - `search`:        ricerca libera su tutte le colonne (case-insensitive)

    Le righe vengono restituite come lista di dizionari.
    """
    try:
        conn = get_db_connection()
        cur  = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        schema_ident = psycopg2.extensions.quote_ident(schema, cur)
        table_ident  = psycopg2.extensions.quote_ident(table, cur)

        params     = []
        conditions = []
        if status_filter:
            conditions.append('"_status" = %s')
            params.append(status_filter)

        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        cur.execute(f"SELECT * FROM {schema_ident}.{table_ident} {where} ORDER BY 1",
                    params if params else None)
        rows = [dict(r) for r in cur.fetchall()]
        cur.close()
        conn.close()

        # Converte tipi non serializzabili (datetime, Decimal, ecc.)
        import decimal
        for row in rows:
            for k, v in row.items():
                if isinstance(v, datetime):
                    row[k] = v.isoformat()
                elif isinstance(v, decimal.Decimal):
                    row[k] = float(v)
                elif v is None:
                    row[k] = ""

        # Ricerca testo lato server (dopo la query per semplicità)
        if search:
            search_lower = search.lower()
            rows = [r for r in rows if any(search_lower in str(v).lower() for v in r.values())]

        return {"schema": schema, "table": table, "count": len(rows), "rows": rows}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB: {e}")


class UpdateRowRequest(BaseModel):
    original_row: dict
    updated_row:  dict
    key_cols:     list[str]
    audit_cols:   list[str] = ["_source", "_loaded_at", "_xlsx_source", "_zip_source"]
    editable_keys: list[str] = []   # chiavi modificabili (riga cercata con i valori originali)


@app.patch("/db/schema/{schema}/tables/rows", tags=["Database"])
def update_table_row(schema: str, table: str, body: UpdateRowRequest):
    """
    Aggiorna una singola riga identificata dalle colonne chiave.

    - Calcola automaticamente le colonne cambiate (esclude audit e chiavi, tranne le
      editable_keys: la riga è cercata con i valori originali delle chiavi)
    - Aggiorna _loaded_at al timestamp corrente
    - Ritorna 204 se non ci sono modifiche effettive
    """
    if not body.key_cols:
        raise HTTPException(status_code=400, detail="key_cols non può essere vuoto.")

    audit_set = set(body.audit_cols)
    key_set   = set(body.key_cols) - set(body.editable_keys)

    changed = {
        col: body.updated_row[col]
        for col in body.updated_row
        if col not in (audit_set | key_set)
        and str(body.updated_row.get(col, "")) != str(body.original_row.get(col, ""))
    }
    if not changed:
        return {"updated": False, "message": "Nessuna modifica rilevata."}

    try:
        conn = get_db_connection()
        cur  = conn.cursor()

        schema_ident = psycopg2.extensions.quote_ident(schema, cur)
        table_ident  = psycopg2.extensions.quote_ident(table, cur)

        def qi(name): return psycopg2.extensions.quote_ident(name, cur)

        set_clause   = ", ".join(f"{qi(c)} = %s" for c in changed)
        set_vals     = list(changed.values())
        set_vals.append(datetime.now(tz=None))   # _loaded_at

        where_clause = " AND ".join(f"{qi(k)} = %s" for k in body.key_cols)
        where_vals   = [body.original_row[k] for k in body.key_cols]

        cur.execute(
            f'UPDATE {schema_ident}.{table_ident} SET {set_clause}, "_loaded_at" = %s WHERE {where_clause}',
            set_vals + where_vals,
        )
        conn.commit()
        updated = cur.rowcount > 0
        cur.close()
        conn.close()
        return {"updated": updated, "message": "Riga aggiornata." if updated else "Riga non trovata."}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante UPDATE: {e}")


class InsertRowRequest(BaseModel):
    row:      dict
    key_cols: list[str]


@app.post("/db/schema/{schema}/tables/rows", tags=["Database"])
def insert_table_row(schema: str, table: str, body: InsertRowRequest):
    """
    Inserisce una riga in una tabella dello schema stg (es. eccezioni inserite a mano).

    - Solo colonne esistenti e non di audit; la prima colonna chiave (codice dell'oggetto)
      è obbligatoria, le altre possono essere vuote quando il valore dell'ERP è vuoto
      (es. BANKL o BANKN delle coordinate bancarie)
    - _status = 'EXISTS', _source = 'MANUALE', _loaded_at = ora (se le colonne esistono)
    - 409 se esiste già una riga con la stessa chiave
    """
    if schema != "stg":
        raise HTTPException(status_code=400, detail="Inserimento consentito solo nello schema stg.")
    if not body.key_cols:
        raise HTTPException(status_code=400, detail="key_cols non può essere vuoto.")
    if not str(body.row.get(body.key_cols[0], "") or "").strip():
        raise HTTPException(status_code=400, detail=f"Colonna chiave obbligatoria: {body.key_cols[0]}")
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        cur.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s",
            (schema, table),
        )
        table_cols = {r[0] for r in cur.fetchall()}
        if not table_cols:
            raise HTTPException(status_code=404, detail=f"Tabella {schema}.{table} non trovata.")

        def qi(name): return psycopg2.extensions.quote_ident(name, cur)

        values = {c: str(v).strip() for c, v in body.row.items()
                  if c in table_cols and not c.startswith("_") and v is not None}
        if "_status" in table_cols:
            values["_status"] = "EXISTS"
        if "_source" in table_cols:
            values["_source"] = "MANUALE"
        if "_loaded_at" in table_cols:
            values["_loaded_at"] = datetime.now(tz=None)

        for k in body.key_cols:   # chiave vuota = stringa vuota, come nei dati dell'ERP
            values.setdefault(k, "")
        where = " AND ".join(f"{qi(k)} = %s" for k in body.key_cols)
        cur.execute(f"SELECT 1 FROM {qi(schema)}.{qi(table)} WHERE {where}", [values[k] for k in body.key_cols])
        if cur.fetchone():
            raise HTTPException(status_code=409, detail="Esiste già una riga con la stessa chiave: modificala dalla tabella.")

        cols = list(values)
        cur.execute(
            f"INSERT INTO {qi(schema)}.{qi(table)} ({', '.join(qi(c) for c in cols)}) "
            f"VALUES ({', '.join(['%s'] * len(cols))})",
            [values[c] for c in cols],
        )
        conn.commit()
        cur.close()
        conn.close()
        return {"inserted": True, "message": "Riga inserita."}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante INSERT: {e}")


class DeleteRowRequest(BaseModel):
    row:      dict
    key_cols: list[str]


@app.delete("/db/schema/{schema}/tables/rows", tags=["Database"])
def delete_table_row(schema: str, table: str, body: DeleteRowRequest):
    """
    Elimina una singola riga identificata dalle colonne chiave.
    """
    if not body.key_cols:
        raise HTTPException(status_code=400, detail="key_cols non può essere vuoto.")

    try:
        conn = get_db_connection()
        cur  = conn.cursor()

        schema_ident = psycopg2.extensions.quote_ident(schema, cur)
        table_ident  = psycopg2.extensions.quote_ident(table, cur)

        def qi(name): return psycopg2.extensions.quote_ident(name, cur)

        where_clause = " AND ".join(f"{qi(k)} = %s" for k in body.key_cols)
        where_vals   = [body.row[k] for k in body.key_cols]

        cur.execute(f"DELETE FROM {schema_ident}.{table_ident} WHERE {where_clause}", where_vals)
        conn.commit()
        deleted = cur.rowcount > 0
        cur.close()
        conn.close()
        return {"deleted": deleted, "message": "Riga eliminata." if deleted else "Riga non trovata."}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Errore DB durante DELETE: {e}")

import subprocess

@app.get("/system/docker-version")
def get_docker_version():
    """Ritorna la versione di Docker Engine letta a runtime."""
    try:
        result = subprocess.run(
            ["docker", "--version"],
            capture_output=True, text=True, timeout=5
        )
        # Output tipo: "Docker version 27.3.1, build ce12230"
        raw = result.stdout.strip()
        # Estrae solo il numero: "27.3.1"
        version = raw.replace("Docker version ", "").split(",")[0].strip()
        return {"version": version, "raw": raw}
    except Exception as e:
        return {"version": "n/a", "raw": str(e)}

PGADMIN_CONTAINER = os.getenv("PGADMIN_CONTAINER", "mdg_pgadmin")

@app.get("/system/bruin-version")
def get_bruin_version():
    """Ritorna la versione di Bruin CLI installata nel container Bruin."""
    try:
        result = subprocess.run(
            ["docker", "exec", BRUIN_CONTAINER,
             "bruin", "version", "--output", "json", "--timeout", "2s"],
            capture_output=True, text=True, timeout=10
        )
        # Output tipo: {"version":"v0.11.782","commit":"...","latest":"v0.11.782"}
        data = json.loads(result.stdout)
        return {
            "version": data.get("version", "n/a").lstrip("v"),
            "latest":  (data.get("latest") or "").lstrip("v") or None,
        }
    except Exception as e:
        return {"version": "n/a", "latest": None, "raw": str(e)}


@app.get("/system/pgadmin-version")
def get_pgadmin_version():
    """Ritorna la versione di pgAdmin 4 letta da /pgadmin4/version.py nel container."""
    try:
        result = subprocess.run(
            ["docker", "exec", PGADMIN_CONTAINER, "cat", "/pgadmin4/version.py"],
            capture_output=True, text=True, timeout=5
        )
        # Righe tipo: APP_RELEASE = 9 / APP_REVISION = 14 / APP_SUFFIX = ''
        values = dict(re.findall(r"^APP_(RELEASE|REVISION|SUFFIX)\s*=\s*'?([^'\n]*)'?", result.stdout, re.M))
        version = f"{values['RELEASE']}.{values['REVISION']}"
        if values.get("SUFFIX"):
            version += f"-{values['SUFFIX']}"
        return {"version": version}
    except Exception as e:
        return {"version": "n/a", "raw": str(e)}
