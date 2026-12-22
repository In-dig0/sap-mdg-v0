# CLAUDE.md — MDG (Migration Data Governance)

Pipeline di qualità dati per la migrazione da un ERP legacy a **SAP S/4HANA**.
L'ERP produce file di estrazione secondo i modelli SAP; MDG li carica in PostgreSQL,
esegue controlli di coerenza formale e di merito e ne mostra l'esito in una dashboard Streamlit.

> Se un'informazione di questo file non corrisponde al codice, **vale il codice**:
> segnalamelo e proponi l'aggiornamento di questo file.

## Flusso dei dati

1. L'ERP genera N file **ZIP**, uno per step di migrazione (es. `01a_BP_Vettori.zip`,
   `01b_BP_Clienti.zip`, `01c_BP_Fornitori.zip`), ognuno con M file **CSV** con i campi dei modelli SAP.
   Arrivano via **SFTP** (SFTPGo) nel datalake (`in_source_pprod`).
2. Le **tabelle di controllo SAP** (paesi, regioni, banche, ...) arrivano come file **XLSX**.
3. La pipeline **Bruin**:
   - carica i CSV nello schema `raw` (una tabella per file CSV, stesso nome);
   - carica gli XLSX nello schema `ref`;
   - esegue i check (asset `stg.ckNNN_*`) e scrive gli esiti in `stg.check_results`;
   - registra ogni esecuzione in `stg.pipeline_runs` (asset di apertura/chiusura run);
   - unisce i dati validati (`prd_merge_*`) ed esporta gli ZIP per SAP (`prd_export_*`).
4. **Streamlit** mostra cockpit, dettaglio esiti, catalogo controlli e gestione pipeline.

Cartelle del datalake (volumi Docker, montate in Bruin sotto `/project/datalake/`):

| Cartella           | Contenuto                                                         | Caricata da / in                  |
|--------------------|-------------------------------------------------------------------|-----------------------------------|
| `in_source_pprod`  | ZIP/CSV estratti dall'ERP attuale (quello sostituito da S/4HANA); include il semaforo `DATASET_READY.txt` | `ingest_zip_to_raw` → `raw` (i CSV di `DM14_CONTRATTI` in tabelle `<nome>#CONTRATTI`, per non mescolarli con gli ordini DM27; quelli di `DM23-STOCK-LOGICO` in `<nome>#LOGICO`, per non mescolarli con i materiali DM03A) |
| `in_source_sap`    | Tabelle di controllo SAP in XLSX                                  | `ingest_xlsx_to_ref` → `ref`      |
| `in_source_others` | Altri file XLSX di supporto                                       | `ingest_others_to_stg` → `stg`    |
| `in_source_template` | Modelli di importazione SAP in XLSX (`Modello_ZPLT.xlsx`, `Modello_ZSPT.xlsx`, `Modello_ZSPG.xlsx`, `Modello_ZSPP.xlsx`, `Modello_ZPPC.xlsx`), comuni a tutti gli ambienti (un modello in `<AMBIENTE>/` ha la precedenza; `mdg_env.template_file`) | compilati da `prd_sap_template_lib.py` |
| `out_source_mdg`   | Output di MDG: ZIP per il caricamento in SAP (`<file in ingresso>_MDGOUT_YYYYMMDD_HHMI.zip` con data e ora di avvio del run, solo l'ultimo per flusso, `prd_output_lib.py`; con le opzioni del run "Estrazione full" e "Codice BP originale" il nome ha `_MDGOUT_FULL_`, `_MDGOUT_ORIG_` o `_MDGOUT_FULL_ORIG_` e il file non è da caricare in SAP); sottocartelle `excel/` (file Excel per SAP `GruppoProdotti_MDGOUT_YYYYMMDD_HHMI.xlsx`, listini e sconti nel modello SAP `ZPLT_BO_MDGOUT_…`, `ZPLT_BO_USD_…`, `ZSPT_…`, `ZSPG_…`, `ZSPP_…`, `ZPPC_…` se il modello è in `in_source_template`: per queste condizioni solo l'Excel, nessuno ZIP, e la quadratura conta le righe dell'Excel, `Clienti_fattura_email_…`, `Clienti_SpeseIncasso_…`, `Clienti_SpeseImballo_…`, `Fornitori_ContoLavoro_…`, `MASS_Integrazione_EINA_…`), `discarded/` (scarti in Excel per tabella con controllo e motivo, per controllo, dell'ingestione e `RIEPILOGO_SCARTI.xlsx`; `prd_discard_lib.py`), `report/` (oggetti già in SAP: BP, info record cliente-materiale, materiali in `SAP_EXPORT_MARC`; quadratura; in Excel), `test/` (estrazione ristretta), `backup/` (output degli ultimi 10 run, `BKP_<cartella>_YYYYMMDD_HHMI.zip` con data e ora del run che li ha prodotti, `setup.backup_output`) | scritta da `prd_export_*`, `prd_reconcile_zip` |

In Bruin le cartelle `in_source_*` sono montate in sola lettura.

Asset Bruin (`bruin/assets/`): `setup/` (init db, catalogo check, apertura run),
`ingestion/` (caricamento file), `stg/` (check `ckNNN_*`), `prd/` (merge, export, chiusura run).

Schemi PostgreSQL (db `mdg`): `raw`, `ref`, `stg`, `prd`, `usr` (utenti applicativi).

## Servizi (Docker Compose)

| Servizio    | Container       | Cartella         | Ruolo                                                   |
|-------------|-----------------|------------------|---------------------------------------------------------|
| `postgres`  | `mdg_postgres`  | —                | Database MDG (PostgreSQL 18)                            |
| `pgadmin`   | `mdg_pgadmin`   | `pgadmin/`       | Admin UI database                                       |
| `sftp`      | `mdg_sftp`      | `sftpgo/`        | SFTPGo: ingresso file ZIP/XLSX dall'ERP                 |
| `bruin`     | `mdg_bruin`     | `bruin/`         | Orchestratore pipeline (`sleep infinity`, si usa con `docker exec`) |
| `fastapi`   | `mdg_fastapi`   | `api/`           | API REST: avvio pipeline Bruin da Streamlit             |
| `mdg_auth`  | `mdg_auth`      | `auth/api/`      | Autenticazione JWT (FastAPI-Users) e gestione utenti    |
| `streamlit` | `mdg_streamlit` | `streamlit/app/` | Dashboard (`dashboard.py` + `pages/`, vedi sotto)       |

Opzioni del run (pagina Gestione pipeline, "Avvia pipeline"): **Estrazione full** (non esclude
gli oggetti già in SAP: BP in BUT000, info record in KNMT, materiali in MARC; restano le esclusioni
dei controlli) e **Codice BP originale** (BP senza trascodifica nel codice SAP). FastAPI le scrive in
`stg.pipeline_run_request`, `setup.pipeline_run_open` le copia in `stg.pipeline_runs`
(`opt_full`, `opt_original_codes`), gli export le leggono con `prd_output_lib.run_options()`.
I run da terminale usano sempre il comportamento standard.

Pagine Streamlit (`streamlit/app/pages/`): profilo utente, esiti check, catalogo controlli,
gestione pipeline, gestione utenti, consultazione dati,
modifica tabelle, info, log accessi. `pages/backup/` contiene vecchie versioni non attive.

Ruoli applicativi (RBAC): `admin_role` (tutto, gestione utenti), `it_role`
(dashboard, esiti, catalogo, gestione pipeline, PgAdmin), `business_role` (info, dashboard, esiti).

Volumi con nome fisso (`mdg_postgres_data`, `mdg_datalake_*`, `mdg_pgadmin_data`,
`mdg_sftpgo_data`, `mdg_api_logs`): sopravvivono a `docker compose down` e vengono
riagganciati a ogni avvio. **Mai** usare `docker compose down -v` senza conferma esplicita.

Istanze (predisposizione multi-azienda): container, volumi e rete hanno il prefisso `MDG_INSTANCE`
del `.env` (default `mdg`, cioè i nomi di sempre: non cambiarlo su un'istanza esistente, i volumi
non verrebbero più riagganciati). Una nuova istanza = cartella del repository separata con il suo
`.env` (`MDG_INSTANCE`, `COMPOSE_PROJECT_NAME`, porte incluso `AUTH_PORT`, credenziali). Tra i
servizi si usa il nome del servizio (`postgres`, `fastapi`, `mdg_auth`), mai quello del container;
FastAPI riceve i nomi dei container per `docker exec` da `BRUIN_CONTAINER`, `POSTGRES_CONTAINER`,
`PGADMIN_CONTAINER`.

## Ambienti

**Sviluppo locale** — Windows + WSL2 (Ubuntu 24.04), cartella `/mnt/c/DEV/Python/Projects/sap-mdg-v0`.
- `docker-compose.yml` + `docker-compose.override.yml` (letto automaticamente):
  espone le porte sull'host e imposta `restart: "no"`.
- Porte (dal `.env` locale): Streamlit 8503, PgAdmin 8081, SFTPGo WebAdmin 8082,
  SFTP 2222, FastAPI 8002, PostgreSQL 5432. Auth usa la porta 8001
  (`AUTH_PORT` nel `.env`, default 8001).

**Produzione** — VPS Oracle Cloud (OCI), **ARM64 / aarch64** (Ampere A1).
- `docker-compose.yml` + `docker-compose.prod.yml` (l'override locale NON viene letto);
  porte legate a `127.0.0.1` (dietro Nginx), tranne SFTP che è pubblica;
  PostgreSQL non espone porte. `restart: unless-stopped`.
- Bruin non ha un'immagine ARM64 ufficiale: il `bruin/Dockerfile` scarica il binario arm64.
  Ogni nuova immagine o dipendenza deve funzionare **sia su amd64 sia su arm64**.

## Comandi utili

```bash
# Avvio / arresto locale
docker compose up -d
docker compose ps
docker compose down

# Ricostruire un solo servizio dopo una modifica
docker compose up -d --build streamlit

# Log di un servizio
docker logs mdg_streamlit --tail 50

# Bruin
docker exec -it mdg_bruin bruin validate /project/bruin
docker exec -it mdg_bruin bruin lineage /project/bruin

# Query sul database
docker exec -it mdg_postgres psql -U <POSTGRES_USER> -d mdg -c "..."

# Ambiente Python lato host (script di servizio)
uv venv && uv pip install -r requirements-host.txt

# Deploy in produzione (sulla VPS)
git pull
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
# Se il codice di Streamlit è cambiato (pagine aggiunte o rimosse, moduli come mdg_auth.py):
# il codice è montato come volume, quindi --build non ricrea il container e il server tiene
# in memoria il vecchio elenco delle pagine → riavviarlo
docker restart mdg_streamlit
```

## Flusso Git

Repo: https://github.com/In-dig0/sap-mdg-v0 — si lavora **direttamente su `main`**
(niente branch, per semplicità).
1. Sviluppo e test in locale su `main`, commit.
2. `git push` (solo su richiesta esplicita).
3. Sulla VPS: `git pull` + rebuild con i file di produzione (+ `docker restart mdg_streamlit`
   se è cambiato il codice di Streamlit).

Messaggi di commit in italiano, stile Conventional Commits (`feat:`, `fix:`, `chore:`, `docs:`).

## Regole

- **Non leggere, modificare o committare** `.env`, `sftpgo/keys/*` e qualunque credenziale.
  `.bruin.yml` è generato da `setup.sh` a partire dal `.env`: non modificarlo a mano.
- `bruin/config/check_states.json` e `check_states_<AMBIENTE>.json` (stato attivo/inattivo dei check e, nella sezione
  `exclude_output`, il flag "Escludi dall'output", scritti dalla pagina Check Catalog)
  **non è tracciato** da Git: ogni ambiente ha il proprio.
- Esclusione dall'output: un record che non supera un check è escluso dai file per SAP solo
  se il check è attivo e ha il flag attivo (`prd_merge_lib.exclusion_enabled`). I check che
  la supportano e il default del flag sono elencati in fondo a `setup_check_catalog.sql`.
- **Fine riga LF** su tutti i file (girano nei container Linux), imposto da
  `.gitattributes` (`* text=auto eol=lf`). Controllo: `git ls-files --eol | grep crlf` deve essere vuoto.
- **Nomi file**: attenzione alle maiuscole (Windows non le distingue, Linux sì);
  per rinominare usare `git mv`.
- Modifiche a `docker-compose.yml` impattano anche la produzione: verificare sempre
  la compatibilità con `docker-compose.prod.yml`.
- Ambienti SAP (sistema + mandante, es. DS4-200; DS4 sviluppo, QS4 quality, PS4 produzione): registro in `cfg.environments` del DB comune
  (API `/environments`), un DB per ambiente (`mdg_<sistema>_<mandante>`) e sottocartelle `<AMBIENTE>`
  nel datalake. Il run per ambiente parte con `docker exec mdg_bruin sh /project/bruin/run_env.sh <AMBIENTE>`
  (connessione temporanea al DB dell'ambiente + `MDG_ENV`); senza ambiente vale `DEFAULT`.
  Un ambiente nasce sempre per copia di un altro (`pg_dump`: struttura / staging / tutto), perché la
  pipeline richiede che tutte le tabelle esistano. Streamlit: selettore dell'ambiente nella barra laterale
  (`mdg_env_ui.py`; scelta obbligatoria dopo il login, ricordata fino al logout, DEFAULT non proposto;
  le pagine sui dati si fermano finché non è scelto), pagina "Ambienti SAP"; FastAPI rifiuta `/pipeline/run`
  senza ambiente; le chiamate a FastAPI portano l'intestazione `X-MDG-Env`
  (database e cartelle della richiesta). Con un ambiente i file di output hanno l'ambiente nel nome
  (`…_MDGOUT_DS4-200_…`) e lo stato dei controlli è in `bruin/config/check_states_<AMBIENTE>.json`.
  Ogni ambiente riceve dall'ERP le sue estrazioni (`in_source_pprod/<AMBIENTE>/`, idem per `in_source_sap`
  e `in_source_others`). L'ambiente `DEFAULT` (DB `mdg`, cartelle principali) resta come riserva.
- Negli asset Python connessione al DB e cartelle del datalake si leggono da `bruin/assets/mdg_env.py`
  (`DB_CONFIG`, `IN_PPROD`, `IN_SAP`, `IN_OTHERS`, `OUT_MDG`, `CHECK_STATES_FILE`), mai scritti nel codice:
  dipendono dall'ambiente SAP del run (variabile `MDG_ENV`; senza, ambiente `DEFAULT` = DB `mdg` e cartelle principali).
- I check Bruin devono restare **idempotenti** (rilanciabili senza duplicare risultati).
- Interfaccia utente e messaggi dei check in **italiano**.
- Prima di dichiarare conclusa una modifica: ricostruire il servizio interessato
  e verificarne il funzionamento (log, pagina Streamlit o esecuzione pipeline).

## Evolutive in corso

- Ambienti SAP: strumento di copia dello staging tra ambienti (correzioni `_STG`, elenchi, catalogo
  controlli), per allineare QS4/PS4 a DS4-200; decidere il futuro dell'ambiente `DEFAULT`.
- Flusso `DM02A_MM-Clasmat` (classificazione materiali, CSV `S_CLF_MAT_*`): controlli CK226
  (chiave duplicata nel file) e CK539 (materiale in `SAP_EXPORT_MARC`), export `prd.export_clasmat_zip`
  (cliente di `TG_CODCLIENTE` trascodificato con `BU_SORT2` di BUT000; CK540 segnala i clienti
  vuoti o senza BP, le cui righe non sono esportate). ZIP integrativo `DM02A_MM-Clasmat_IBP`
  (`prd.export_clasmat_ibp_zip`): classe `ZINTEGRATION` e `SY_EXPORT_IBP` = 1 per i materiali di
  `Classificazione_IBP.xlsx` (`in_source_others`, ricaricato a ogni run); fuori dalla quadratura.
- Listini di vendita (`ZPLT_BO.zip` e `ZPLT_FA.zip`, articoli di Bologna e di Faenza, in euro; `ZPLT_BO_USD.zip` e
  `ZPLT_FA_USD.zip`, in dollari; ognuno con il CSV dello stesso nome; prezzo base `ZPLT` per IT10-10 Aftermarket e IT10-20 OEM; tabelle in
  `ck_query_lib.PRICE_TABLES`): controlli CK541 (materiale in `SAP_EXPORT_MARA`), CK542 (area vendite
  in `SAP_EXPORT_MVKE`), CK543 (unità di misura = `MEINS` di MARA, ST = PZ, L = LT), CK544 (importo
  maggiore di zero), con esclusione dall'output attiva di default; CK545 (stesso prezzo con importi
  diversi tra Bologna e Faenza, nella stessa divisa) solo Warning, senza esclusione; export `prd.export_listini_zip`.
- Sconti cliente (`ZSPT_BO.zip` e `ZSPT_FA.zip`, condizione `ZSPT`; tabella 902 = conto cliente `Customer`,
  901 = destinatario merci `ShipToParty`; tabelle in `ck_query_lib.DISCOUNT_TABLES`): l'intestazione dei file
  non ha la colonna `ETag` (i dati sì), quindi i valori sono spostati di una colonna (lo sconto è sotto
  `ConditionRateValueUnit`, `ck_query_lib.discount_amount_col`); il file per SAP la riproduce tale e quale.
  Controlli CK546 (cliente / destinatario con un solo BP in BUT000 per `BU_SORT2`; Error, riga sempre esclusa),
  CK547 (stesso sconto con valori diversi tra Bologna e Faenza; Warning, senza esclusione) e CK548 (sconto non
  negativo; Warning, esclusione dall'output attiva di default); export `prd.export_sconti_zip` con `Customer` e `ShipToParty` trascodificati nel BP SAP.
- Sconti ZSPG (cliente / gruppo prezzi materiale) e ZSPP (cliente / materiale): `ZSPG_ZSPP_BO.zip` e
  `ZSPG_ZSPP_FA.zip` con il CSV dello stesso nome (tabelle in `ck_query_lib.COND_TABLES`); le condizioni ZSPP
  a scaglioni hanno righe di scaglione (`ConditionIsScale` = X) con lo stesso `ConditionRecord`, escluse
  sempre insieme alla testata. Controlli CK549 (cliente / destinatario con un BP in BUT000), CK550 (ZSPP,
  area vendite del materiale in MVKE), CK551 (ZSPG, gruppo prezzi in `SAP_EXPORT_T178`), CK552 (sconto o
  scaglione positivo, Warning), con esclusione dall'output attiva di default; CK553 (valori diversi tra
  Bologna e Faenza) solo Warning. Export `prd.export_sconti_zspg_zspp_zip`: un file per tipo condizione
  (`ZSPG_BO`, `ZSPP_BO`, `ZSPG_FA`, `ZSPP_FA`), `Customer` e `ShipToParty` trascodificati nel BP SAP.
- Prezzi cliente / materiale ZPPC (`ZPPC_BO.zip` e `ZPPC_FA.zip` con il CSV dello stesso nome; tabella 905 =
  `Customer`, 904 = `ShipToParty`; tabelle in `ck_query_lib.PPC_TABLES`): come ZSPT l'intestazione non ha `ETag`
  (`ck_query_lib.data_col` trova la colonna con i dati), con righe di scaglione come ZSPP. Controlli CK554 (cliente /
  destinatario con un BP in BUT000), CK555 (materiale in `SAP_EXPORT_MARA`), CK556 (area vendite in MVKE, solo per i
  materiali in MARA), CK557 (prezzo maggiore di zero, scaglioni non negativi), tutti Error con esclusione dall'output
  attiva di default; CK558 (scaglione con prezzo zero; Warning, esclusione attiva di default che toglie solo la riga
  dello scaglione); CK559 (stessa condizione con prezzo o scaglioni diversi tra Bologna e Faenza; Warning, senza
  esclusione); export `prd.export_prezzi_cliente_zip` con `Customer` e `ShipToParty` trascodificati nel BP SAP.
- Ordini di vendita aperti (`DM25_SD-OrdVen.zip`: `S_VBAK`, `S_VBAP`, `S_VBAP_COND`, `S_VBEP`, `S_VBPA`; le righe di
  `S_VBPA` hanno un separatore finale in più, tolto in ingestione, `TRAILING_SEPARATOR_TABLES`): controlli CK560
  (completezza tra le tabelle), CK561 (partner con un BP in BUT000 per `BU_SORT2`; esclude l'ordine intero), CK562
  (vettore `SP` con un BP per `BU_SORT1`; esclude solo la riga SP), CK582 (`ZTERM` di `S_VBAK` in `SAP_EXPORT_T052`; esclude l'ordine intero), CK583 (committente con BP
  del gruppo ZDM: un solo cliente in `SAP_EXPORT_KNVP` con il BP come destinatario merci WE nell'area vendite dell'ordine,
  scritto in AG, RG e RE; esclude l'ordine intero), CK563 (materiale in MARC nella divisione), CK564
  (area vendite in MVKE), CK565 (stato 07/08, `VMSTA` di MVKE), CK567 (prezzo e quantità maggiori di zero), tutti Error con esclusione
  dall'output attiva di default (della posizione, o dell'ordine se non ne restano); CK566 (data di consegna passata)
  solo Warning. Export `prd.export_ordini_vendita_zip` (ZIP) con `KUNNR` trascodificato nel BP SAP e `ZZIHREZ_E` di `S_VBAP`
  senza spazi e troncato a 12 caratteri (`TRUNCATE_COLS`). Data cardine (solo nel file per SAP): con
  `ZZ1_MILESTONEDATEASSIG_SDI` valorizzata lo stato `ZZ1_MILESTONEDATESTATU_SDI` è `A` e `ZZ1_DATACONSEGNACLIENT_SDI` è
  uguale alla data cardine; se la data cardine è successiva alla data di riferimento dell'ambiente (`so_ref_date` di
  `cfg.environments`, pagina Ambienti SAP, letta con `mdg_env.env_setting`; vuota = regola non applicata) i sei campi
  `ZZ1_*` della data cardine sono vuoti (`MILESTONE_CLEAR`).
- Origine preferenziale negli info record acquisti (`ORIGINE_MERCI_2026_2027_ENTRATE_2025.zip` con il CSV dello
  stesso nome, `ck_query_lib.ORIGIN_TABLE`: se il nome del file cambia va aggiornato lì): Excel
  `excel/MASS_Integrazione_EINA_MDGOUT_…` per l'aggiornamento massivo di EINA (`prd.export_origine_inforecord_xlsx`).
  Valgono solo le righe con `ORIGINE_UE` YES / SI, NO o DDT; `INFNR` e `LIFNR` da `SAP_EXPORT_EINA` (senza i cancellati).
  Controlli CK568 (fornitore con un BP in BUT000), CK569 (materiale in EINA), CK570 (coppia in EINA), Error con
  esclusione attiva di default (anche a flag spento la riga resta fuori: manca l'info record); CK571 (paese non in
  `SAP_EXPORT_T005S` o scadenza non valida: campo vuoto) e CK572 (riga ripetuta, precedenza YES, NO, DDT) solo Warning.
  Controlli ed export usano la stessa query (`ck_query_lib.origin_rows_sql`).
- Giacenze fisiche (`DM22_STOCK-FISICO.zip`: `UBICAZIONI-B` = Sala Bolognese, magazzino `SB01`, divisione IT11;
  `UBICAZIONI-F` = Faenza, `FA01`, IT12; `ck_query_lib.STOCK_TABLES`; campi riempiti con spazi): controlli CK573
  (ubicazione `LGPLA` in `SAP_EXPORT_LAGP` con `LGNUM` + `LGPLA`), CK574 (`BATCH` indicato solo per i materiali gestiti a
  partita, `XCHPF` di MARC), CK575 (`BATCH` obbligatorio per i materiali gestiti a partita), CK580 (materiale e divisione in MARC), categoria `STK`, Error con
  esclusione dall'output attiva di default. Export `prd.export_stock_fisico_zip` (ZIP con gli stessi CSV, valori senza
  spazi iniziali e finali). Le date non valide di `SAP_EXPORT_LAGP.xlsx` sono lette come testo (`ingest_xlsx_to_ref`).
- Giacenze logiche (`DM23-STOCK-LOGICO.zip`: testate `S_MARA` e posizioni `S_MARD`, stessi nomi dei materiali DM03A, quindi in
  raw `S_MARA#LOGICO` e `S_MARD#LOGICO`; `ck_query_lib.logic_rows_sql`): controlli CK576 (materiale e divisione in MARC), CK577
  (`CHARG` indicato solo per i materiali gestiti a partita), CK578 (`LIFNR` con un solo BP, `BU_SORT1` come gli info record),
  CK579 (`CHARG` obbligatorio per i materiali gestiti a partita), categoria `STK`, Error con esclusione dall'output attiva di
  default. Export `prd.export_stock_logico_zip` (ZIP) con `LIFNR` trascodificato nel BP SAP; la testata è esclusa se non le
  restano posizioni.
- Descrizioni dei materiali in altre lingue (`S_MAKT_STG.xlsx` in `in_source_others`, ricaricato a ogni run,
  colonne `PRODUCT(k/*)`, `SPRAS(k/*)`, `MAKTX(*)`; `ck_query_lib.makt_stg_rows_sql`): `prd.export_materiali_zip` le aggiunge
  a `S_MAKT.csv` per i materiali di `S_MARA` (DM03A) e le lingue che l'ERP non ha (se c'è già vale l'ERP), con le esclusioni
  delle altre righe (già in SAP, CK016). Le righe senza materiale, con lingua non valida o ripetute vanno in
  `discarded/S_MAKT_STG_discarded.xlsx`; le aggiunte in `report/<ZIP>_descrizioni_S_MAKT_STG.xlsx` (lette dalla quadratura).
  Controllo CK581 (descrizione oltre 40 caratteri, ERP e STG), Error con esclusione dall'output attiva di default (solo la riga).
