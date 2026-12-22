/* @bruin
name: setup.check_catalog
type: pg.sql
depends:
  - setup.init_db
description: >
  Catalogo check MDG con naming convention:
    CK001-CK099  → SAP_REF      (coerenza tabelle di riferimento SAP)
    CK201-CK299  → EXISTENCE    (esistenza dato obbligatorio / duplicati)
    CK401-CK499  → CROSS_TABLE  (coerenza referenziale tra tabelle dello stesso ZIP)
    CK501-CK599  → CROSS_SOURCE (coerenza referenziale tra tabelle di ZIP/sorgenti diversi)
    CK801-CK899  → EXT_REF      (verifiche tramite servizi esterni)
  Categorie (category): BP, MAT, CLF, BOM, ROUTING, PIR, CMIR, PRICE, PO, CONTR
  (etichette in streamlit/app/pages/2_check_catalog.py).
connection: mdg_postgres
@bruin */

ALTER TABLE stg.check_catalog
    ADD COLUMN IF NOT EXISTS check_type VARCHAR(20) NOT NULL DEFAULT 'EXISTENCE';

-- Esclusione dall'output dei record che non superano il controllo:
--   exclude_supported: l'export/merge del flusso sa escludere le righe del check (impostato qui);
--   exclude_output:    esclusione attiva (default qui sotto, scelta dell'utente in
--                      check_states.json applicata da setup.apply_check_states).
-- Un record è escluso solo se il check è attivo e exclude_output è attivo.
ALTER TABLE stg.check_catalog
    ADD COLUMN IF NOT EXISTS exclude_supported BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS exclude_output    BOOLEAN NOT NULL DEFAULT FALSE;

INSERT INTO stg.check_catalog (
    check_id, check_desc, category, target_table,
    target_field, ref_table, severity, check_type, is_active, updated_at
)
VALUES
    -- SAP_REF — CK001-CK004
    ('CK001','Fornitori: il paese dell''indirizzo deve esistere tra i paesi configurati in SAP',
     'BP','S_SUPPL_GEN#ZBP_DatiGenerali','COUNTRY',
     'ref.SAP_EXPORT_T005S (LAND1)','Error','SAP_REF',TRUE,NOW()),

    ('CK002','Fornitori: la provincia/regione dell''indirizzo deve esistere in SAP per il paese indicato',
     'BP','S_SUPPL_GEN#ZBP_DatiGenerali','COUNTRY + REGION',
     'ref.SAP_EXPORT_T005S (LAND1+BLAND)','Error','SAP_REF',TRUE,NOW()),

    ('CK003','Clienti: il paese dell''indirizzo deve esistere tra i paesi configurati in SAP',
     'BP','S_CUST_GEN#ZBP-DatiGenerali','COUNTRY(*)',
     'ref.SAP_EXPORT_T005S (LAND1)','Error','SAP_REF',TRUE,NOW()),

    ('CK004','Clienti: la provincia/regione dell''indirizzo deve esistere in SAP per il paese indicato',
     'BP','S_CUST_GEN#ZBP-DatiGenerali','COUNTRY(*) + REGION',
     'ref.SAP_EXPORT_T005S (LAND1+BLAND)','Error','SAP_REF',TRUE,NOW()),

    ('CK005','Fornitori estesi da clienti (05a), dati di società: la condizione di pagamento deve esistere in SAP',
     'BP','S_SUPPL_COMPANY#ZBP_AddDatiSocieta','ZTERM1',
     'ref.SAP_EXPORT_T052 (ZTERM)','Error','SAP_REF',TRUE,NOW()),

    ('CK006','Fornitori, dati di società: la condizione di pagamento deve esistere in SAP',
     'BP','S_SUPPL_COMPANY#ZBP_DatiSocieta','ZTERM1',
     'ref.SAP_EXPORT_T052 (ZTERM)','Error','SAP_REF',TRUE,NOW()),
     
    ('CK007','Clienti, dati di società: la condizione di pagamento deve esistere in SAP',
     'BP','S_CUST_COMPANY#ZBP-DatiSocieta','ZTERM1',
     'ref.SAP_EXPORT_T052 (ZTERM)','Error','SAP_REF',TRUE,NOW()),

    ('CK008','Fornitori, dati di società: la modalità di pagamento deve esistere in SAP',
     'BP','S_SUPPL_COMPANY#ZBP_DatiSocieta','ZWELS_01',
     'ref.SAP_EXPORT_T042Z (ZLSCH)','Error','SAP_REF',TRUE,NOW()),

    ('CK009','Fornitori estesi da clienti (05a), dati di società: la modalità di pagamento deve esistere in SAP',
     'BP','S_SUPPL_COMPANY#ZBP_AddDatiSocieta','ZWELS_01',
     'ref.SAP_EXPORT_T042Z (ZLSCH)','Error','SAP_REF',TRUE,NOW()),

    ('CK010','Clienti, dati di società: la modalità di pagamento deve esistere in SAP',
     'BP','S_CUST_COMPANY#ZBP-DatiSocieta','ZWELS_01',
     'ref.SAP_EXPORT_T042Z (ZLSCH)','Error','SAP_REF',TRUE,NOW()),

    ('CK011','Fornitori, dati di società: il conto di riconciliazione deve essere tra quelli previsti per i fornitori',
     'BP','S_SUPPL_COMPANY#ZBP_DatiSocieta','AKONT(*)',
     'ref.SAP_Conto_Riconciliazione_Fornitori (Cod_Conto)','Error','SAP_REF',TRUE,NOW()),

    ('CK012','Clienti, dati di società: il conto di riconciliazione deve essere tra quelli previsti per i clienti',
     'BP','S_CUST_COMPANY#ZBP-DatiSocieta','AKONT(*)',
     'ref.SAP_Conto_Riconciliazione_Clienti (Cod_Conto)','Error','SAP_REF',TRUE,NOW()),

    ('CK013','Fornitori estesi da clienti (05a), dati di società: il conto di riconciliazione deve essere tra quelli previsti per i fornitori',
     'BP','S_SUPPL_COMPANY#ZBP_AddDatiSocieta','AKONT(*)',
     'ref.SAP_Conto_Riconciliazione_Fornitori (Cod_Conto)','Error','SAP_REF',TRUE,NOW()),

    ('CK014','Materiali: il gruppo merci esterno, se indicato, deve esistere in SAP',
     'MAT','S_MARA','EXTWG',
     'ref.SAP_EXPORT_TWEW (EXTWG)','Error','SAP_REF',TRUE,NOW()),

    ('CK015','Materiali: il gruppo merci è obbligatorio e deve esistere in SAP',
     'MAT','S_MARA','MATKL',
     'ref.SAP_EXPORT_T023 (MATKL)','Error','SAP_REF',TRUE,NOW()),
   
    ('CK016','Materiali: il tipo materiale è obbligatorio e deve esistere in SAP',
     'MAT','S_MARA','MTART(*)',
     'ref.SAP_EXPORT_T134 (MTART)','Error','SAP_REF',TRUE,NOW()),

    ('CK017','Materiali: pesi netto e lordo obbligatori e maggiori di zero (lordo non inferiore al netto), con unità di peso; per gli imballi solo il peso lordo',
     'MAT','S_MARA','NTGEW + BRGEW + GEWEI',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK018','Materiali: la gerarchia prodotto, se indicata, deve esistere in SAP',
     'MAT','S_MARA','PRDHA',
     'ref.SAP_EXPORT_PRDHA (PRDHA)','Error','SAP_REF',TRUE,NOW()),

    ('CK019','Materiali, dati di divisione: il gruppo acquisti, se indicato, deve esistere in SAP',
     'MAT','S_MARC','EKGRP',
     'ref.SAP_EXPORT_T024 (EKGRP)','Error','SAP_REF',TRUE,NOW()),

    ('CK020','Materiali, dati di divisione: per i materiali acquistati (approvvigionamento esterno o misto) il gruppo acquisti è obbligatorio',
     'MAT','S_MARC','EKGRP',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK021','Materiali, dati di divisione: il responsabile della pianificazione MRP deve esistere in SAP per la divisione',
     'MAT','S_MARC','WERKS(k/*) + DISPO',
     'ref.SAP_EXPORT_T024D (WERKS+DISPO)','Error','SAP_REF',TRUE,NOW()),

    ('CK022','Materiali, dati di valorizzazione: la classe di valorizzazione è obbligatoria e deve esistere in SAP',
     'MAT','S_MBEW','BKLAS(*)',
     'ref.SAP_EXPORT_T025 (BKLAS)','Error','SAP_REF',TRUE,NOW()),

    ('CK023','Materiali: lo stato del materiale è obbligatorio e deve esistere in SAP',
     'MAT','S_MARA','MSTAE',
     'ref.SAP_EXPORT_T141 (MMSTA)','Error','SAP_REF',TRUE,NOW()),

    ('CK024','Materiali, dati di divisione: il profit center è obbligatorio e deve esistere in SAP',
     'MAT','S_MARC','PRCTR',
     'ref.SAP_EXPORT_CEPC (PRCTR)','Error','SAP_REF',TRUE,NOW()),
     
    ('CK025','Materiali, dati di vendita: il gruppo prezzi materiale, se indicato, deve esistere in SAP',
     'MAT','S_MVKE','KONDM',
     'ref.SAP_EXPORT_T178 (KONDM)','Error','SAP_REF',TRUE,NOW()),

    ('CK026','Materiali, dati di divisione: il tipo di approvvigionamento è obbligatorio e deve esistere in SAP',
     'MAT','S_MARC','BESKZ',
     'ref.SAP_EXPORT_T460A (BESKZ)','Error','SAP_REF',TRUE,NOW()),
     
    ('CK027','Materiali, dati di divisione: il tipo di approvvigionamento speciale, se indicato, deve esistere in SAP',
     'MAT','S_MARC','SOBSL',
     'ref.SAP_EXPORT_T460A (SOBSL)','Error','SAP_REF',TRUE,NOW()),

    ('CK028','Materiali, dati di divisione: il gruppo di verifica disponibilità è obbligatorio e deve esistere in SAP',
     'MAT','S_MARC','MTVFP',
     'ref.SAP_EXPORT_TMVF (MTVFP)','Error','SAP_REF',TRUE,NOW()),

    ('CK030','Clienti, dati di società: la condizione di pagamento è obbligatoria e deve esistere in SAP',
     'BP','S_CUST_COMPANY#ZBP-DatiSocieta','ZTERM',
     'ref.SAP_EXPORT_T052 (ZTERM)','Error','SAP_REF',TRUE,NOW()),

    ('CK031','Fornitori, dati di società: modalità di pagamento obbligatoria ed esistente in SAP (doppione di CK008, disattivato)',
     'BP','S_SUPPL_COMPANY#ZBP_DatiSocieta','ZWELS_01',
     'ref.SAP_EXPORT_T042Z (ZLSCH)','Error','SAP_REF',FALSE,NOW()),

    ('CK032','Clienti, dati di società: modalità di pagamento obbligatoria ed esistente in SAP (doppione di CK010, disattivato)',
     'BP','S_CUST_COMPANY#ZBP-DatiSocieta','ZWELS_01',
     'ref.SAP_EXPORT_T042Z (ZLSCH)','Error','SAP_REF',FALSE,NOW()),

    ('CK033','Materiali, dati di vendita: la gerarchia prodotto è obbligatoria e deve esistere in SAP',
     'MAT','S_MVKE','PRDHA',
     'ref.SAP_EXPORT_PRDHA (PRDHA)','Error','SAP_REF',TRUE,NOW()),

    ('CK034','Codici doganali: il codice di nomenclatura doganale è obbligatorio e deve esistere nell''elenco dei codici UE',
     'MAT','S_MARITC','COMCO(k/*)',
     'ref.SAP_CommodityCodesEU01 (codice)','Error','SAP_REF',TRUE,NOW()),

    ('CK041','Fornitori, correzioni manuali (STG): il paese corretto deve esistere tra i paesi configurati in SAP',
     'BP','S_SUPPL_GEN#ZBP/ZDM_DatiGenerali_STG','COUNTRY',
     'ref.SAP_EXPORT_T005S (LAND1)','Error','SAP_REF',TRUE,NOW()),

    ('CK042','Fornitori, correzioni manuali (STG): la provincia/regione corretta deve esistere in SAP per il paese indicato',
     'BP','S_SUPPL_GEN#ZBP/ZDM_DatiGenerali_STG','COUNTRY + REGION',
     'ref.SAP_EXPORT_T005S (LAND1+BLAND)','Error','SAP_REF',TRUE,NOW()),
     
    ('CK043','Clienti, correzioni manuali (STG): il paese corretto deve esistere tra i paesi configurati in SAP',
     'BP','S_CUST_GEN#ZBP_DatiGenerali_STG','COUNTRY(*)',
     'ref.SAP_EXPORT_T005S (LAND1)','Error','SAP_REF',TRUE,NOW()),

    ('CK044','Clienti, correzioni manuali (STG): la provincia/regione corretta deve esistere in SAP per il paese indicato',
     'BP','S_CUST_GEN#ZBP_DatiGenerali_STG','COUNTRY(*) + REGION',
     'ref.SAP_EXPORT_T005S (LAND1+BLAND)','Error','SAP_REF',TRUE,NOW()),
     
    ('CK045','Destinatari merci, correzioni manuali (STG): il paese corretto deve esistere tra i paesi configurati in SAP',
     'BP','S_CUST_GEN#ZDM_DatiGenerali_STG','COUNTRY(*)',
     'ref.SAP_EXPORT_T005S (LAND1)','Error','SAP_REF',TRUE,NOW()),

    ('CK048','Coordinate bancarie dei clienti: per le banche italiane, ABI e CAB devono corrispondere a una banca censita in SAP',
     'BP','S_CUST_BANK_DATA#ZBP-AppoggioBanca','BANKL(k)',
     'ref.SAP_EXPORT_BNKA_IT (BANKS+BANKL)','Error','SAP_REF',TRUE,NOW()),

    ('CK047','Coordinate bancarie dei fornitori (anche 05a): per le banche italiane, ABI e CAB devono corrispondere a una banca censita in SAP',
     'BP','S_SUPP_BANK#ZBP_AppoggioBanca / AddAppoggioBanca','BANKL(k)',
     'ref.SAP_EXPORT_BNKA_IT (BANKS+BANKL)','Error','SAP_REF',TRUE,NOW()),

    ('CK049','Fornitori: il tipo e il codice di ritenuta d''acconto devono esistere in SAP',
     'BP','S_SUPPL_WITH_TAX#ZBP_RitenAcco','WITHT(k/*) + WT_WITHCD',
     'ref.SAP_EXPORT_T059Z (WITHT+WT_WITHCD)','Error','SAP_REF',TRUE,NOW()),

    ('CK050','Fornitori estesi da clienti (05a): il tipo e il codice di ritenuta d''acconto devono esistere in SAP',
     'BP','S_SUPPL_WITH_TAX#ZBP_AddRitenAcco','WITHT(k/*) + WT_WITHCD',
     'ref.SAP_EXPORT_T059Z (WITHT+WT_WITHCD)','Error','SAP_REF',TRUE,NOW()),

    ('CK051','Fornitori: il settore industriale deve esistere in SAP per il sistema di classificazione indicato',
     'BP','S_SUPPL_INDUSTRY#ZBP_SettoriIndust','ISTYPE(k/*) + IND_SECTOR(k/*)',
     'ref.SAP_EXPORT_TB038A (ISTYPE+IND_SECTOR)','Error','SAP_REF',TRUE,NOW()),

    ('CK052','Fornitori estesi da clienti (05a): il settore industriale deve esistere in SAP per il sistema di classificazione indicato',
     'BP','S_SUPPL_INDUSTRY#ZBP_AddSettoriIndust','ISTYPE(k/*) + IND_SECTOR(k/*)',
     'ref.SAP_EXPORT_TB038A (ISTYPE+IND_SECTOR)','Error','SAP_REF',TRUE,NOW()),

    ('CK046','Destinatari merci, correzioni manuali (STG): la provincia/regione corretta deve esistere in SAP per il paese indicato',
     'BP','S_CUST_GEN#ZDM_DatiGenerali_STG','COUNTRY(*) + REGION',
     'ref.SAP_EXPORT_T005S (LAND1+BLAND)','Error','SAP_REF',TRUE,NOW()),

    ('CK053','Interlocutori dei fornitori: l''indirizzo e-mail deve essere scritto correttamente',
     'BP','S_SUPPL_CONT#ZBP-AddInterlocutore','E_MAIL_B',
     NULL,'Error','FORMAT',TRUE,NOW()),

    ('CK054','Interlocutori dei clienti: l''indirizzo e-mail deve essere scritto correttamente',
     'BP','S_CUST_CONT#ZBP-AddInterlocutore','E_MAIL_B',
     NULL,'Error','FORMAT',TRUE,NOW()),

    ('CK057','Clienti, dati di vendita: il gruppo clienti 5 è obbligatorio e deve esistere in SAP (il valore ''???'' viene esportato vuoto)',
     'BP','S_CUST_SALES_DATA#ZBP-DatiVendite','KVGR5',
     'ref.SAP_EXPORT_TVV5 (KVGR5)','Warning','SAP_REF',TRUE,NOW()),

    ('CK058','Destinatari merci, dati di vendita: il gruppo clienti 5 è obbligatorio e deve esistere in SAP (il valore ''???'' viene esportato vuoto; escluso l''ufficio vendite SUP)',
     'BP','S_CUST_SALES_DATA#ZDM-DatiVendite','KVGR5',
     'ref.SAP_EXPORT_TVV5 (KVGR5)','Warning','SAP_REF',TRUE,NOW()),

    ('CK059','Clienti, dati di vendita: il gruppo clienti è obbligatorio e deve esistere in SAP (se manca viene esportato 04)',
     'BP','S_CUST_SALES_DATA#ZBP-DatiVendite','KDGRP',
     'ref.SAP_EXPORT_T151 (KDGRP)','Error','SAP_REF',TRUE,NOW()),

    ('CK060','Ordini di acquisto: il gruppo acquisti è obbligatorio e deve esistere in SAP',
     'PO','S_EKKO','EKGRP',
     'ref.SAP_EXPORT_T024 (EKGRP)','Error','SAP_REF',TRUE,NOW()),

    ('CK061','Ordini di acquisto: la condizione di pagamento è obbligatoria e deve esistere in SAP',
     'PO','S_EKKO','ZTERM',
     'ref.SAP_EXPORT_T052 (ZTERM)','Error','SAP_REF',TRUE,NOW()),

    ('CK062','Ordini di acquisto: il fornitore deve avere il codice SAP (trascodifica del codice del vecchio ERP)',
     'PO','S_EKKO','LIFNR(*)',
     'ref.SAP_EXPORT_BUT000 (PARTNER, BU_SORT1; fornitori 05a REF_KUNNR + BU_SORT2)','Error','SAP_REF',TRUE,NOW()),

    ('CK063','Business Partner (clienti, destinatari merci, fornitori): la società partner intercompany, se indicata, deve esistere in SAP',
     'BP','S_CUST_GEN#ZBP/ZDM-DatiGenerali + S_SUPPL_GEN#ZBP/ZDM_DatiGenerali','VBUND',
     'ref.SAP_EXPORT_T880 (RCOMP)','Error','SAP_REF',TRUE,NOW()),

    ('CK055','Coordinate bancarie dei fornitori (anche 05a): per le banche estere, la banca deve essere riconoscibile in SAP dal codice banca, dall''IBAN o dallo SWIFT',
     'BP','S_SUPP_BANK#ZBP_AppoggioBanca / AddAppoggioBanca','BANKL(k) / IBAN(k) / BKREF (SWIFT)',
     'ref.SAP_EXPORT_BNKA_UE (BANKS+BANKL)','Error','SAP_REF',TRUE,NOW()),

    ('CK056','Coordinate bancarie dei clienti: per le banche estere, la banca deve essere riconoscibile in SAP dal codice banca, dall''IBAN o dallo SWIFT',
     'BP','S_CUST_BANK_DATA#ZBP-AppoggioBanca','BANKL(k) / IBAN(k) / BKREF (SWIFT)',
     'ref.SAP_EXPORT_BNKA_UE (BANKS+BANKL)','Error','SAP_REF',TRUE,NOW()),

    -- EXISTENCE — CK201, CK203 (is_active=FALSE come da DB locale; CK202/CK204 eliminati, vedi fondo file)
    ('CK201','Fornitori: la partita IVA è obbligatoria per i soggetti UE ed extra UE',
     'BP','S_SUPPL_TAXNUMBERS#ZBP_CodiciFisc','TAXNUM(*)',
     NULL,'Error','EXISTENCE',FALSE,NOW()),

    ('CK203','Clienti: la partita IVA è obbligatoria per i soggetti UE ed extra UE',
     'BP','S_CUST_TAXNUMBERS#ZBP-CodiciFisc','TAXNUM(*)',
     NULL,'Error','EXISTENCE',FALSE,NOW()),

    ('CK205','Info record acquisti, condizioni: l''importo della condizione (prezzo) è obbligatorio',
     'PIR','S_COND#INFORCOND','KBETR_EXT',
     NULL,'Error','EXISTENCE',FALSE,NOW()),

    ('CK206','Info record acquisti, scaglioni: il prezzo di ogni scaglione è obbligatorio e diverso da zero',
     'PIR','S_SCALES#INFORSCALES','KBETR',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK207','Business Partner: la stessa identità fiscale (codice fiscale, partita IVA o identificativo estero) non deve comparire su fornitori e clienti diversi; ammesso il fornitore 05a con il proprio cliente',
     'BP','ZBP_CodiciFisc + ZBP_AddCodiciFisc (SUPPL) + ZBP-CodiciFisc (CUST)','IT0 / IT1 / IT2',
     NULL,'Warning','EXISTENCE',TRUE,NOW()),

    ('CK208','Clienti intercompany: la società partner è obbligatoria',
     'BP','S_CUST_GEN#ZBP-DatiGenerali','VBUND',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK209','Fornitori intercompany: la società partner è obbligatoria',
     'BP','S_SUPPL_GEN#ZBP_DatiGenerali','VBUND',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK210','Clienti intercompany: il conto di riconciliazione indicato non è ammesso per i clienti intercompany',
     'BP','S_CUST_COMPANY#ZBP-DatiSocieta','AKONT(*)',
     'S_CUST_GEN#ZBP-DatiGenerali (BU_GROUP(*))','Error','EXISTENCE',TRUE,NOW()),

    ('CK211','Fornitori intercompany: il conto di riconciliazione indicato non è ammesso per i fornitori intercompany',
     'BP','S_SUPPL_COMPANY#ZBP_DatiSocieta','AKONT(*)',
     'S_SUPPL_GEN#ZBP_DatiGenerali (BU_GROUP)','Error','EXISTENCE',TRUE,NOW()),

    ('CK213','Coordinate bancarie dei clienti: se è indicata la banca, sono obbligatori anche numero di conto e IBAN',
     'BP','S_CUST_BANK_DATA#ZBP-AppoggioBanca','BANKN(k) + IBAN(k)',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK214','Coordinate bancarie dei fornitori (anche 05a): se è indicata la banca, sono obbligatori anche numero di conto e IBAN',
     'BP','S_SUPP_BANK#ZBP_AppoggioBanca / AddAppoggioBanca','BANKN(k) + IBAN(k)',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK215','Clienti: la ragione sociale (o nome e cognome) è obbligatoria',
     'BP','S_CUST_GEN#ZBP-DatiGenerali','NAMORG1 + NAMORG2 + NAME_FIRST + NAME_LAST',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK216','Fornitori: la ragione sociale (o nome e cognome) è obbligatoria',
     'BP','S_SUPPL_GEN#ZBP_DatiGenerali','NAME_FIRST + NAME_LAST + NAME_FIRST_P + NAME_LAST_P',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK217','Destinatari merci: la ragione sociale (o nome e cognome) è obbligatoria',
     'BP','S_CUST_GEN#ZDM-DatiGenerali','NAMORG1 + NAMORG2 + NAME_FIRST + NAME_LAST',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK218','Clienti, dati di vendita: Incoterm e luogo Incoterm sono obbligatori (se mancano vengono esportati EXW e ''.'')',
     'BP','S_CUST_SALES_DATA#ZBP-DatiVendite','INCO1 + INCO2',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK219','Destinatari merci, dati di vendita: Incoterm e luogo Incoterm sono obbligatori (se mancano vengono esportati EXW e ''.'')',
     'BP','S_CUST_SALES_DATA#ZDM-DatiVendite','INCO1 + INCO2',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK220','Clienti, dati fiscali: ogni riga deve avere l''identificativo fiscale',
     'BP','S_CUST_TAXNUMBERS#ZBP-CodiciFisc','TAXNUM(*)',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK221','Business Partner, correzioni manuali (STG): la via non deve superare 60 caratteri e il complemento d''indirizzo 40',
     'BP','S_CUST_GEN#ZBP/ZDM_DatiGenerali_STG + S_SUPPL_GEN#ZBP/ZDM_DatiGenerali_STG','STREET + STR_SUPPL3',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK222','Ordini di acquisto: Incoterm e luogo Incoterm sono obbligatori',
     'PO','S_EKKO','INCO1 + INCO2_L',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK223','Ordini di acquisto, posizioni: quantità, prezzo e unità di prezzo sono obbligatori e maggiori di zero',
     'PO','S_EKPO','MENGE + NETPR + PEINH',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK224','Ordini di acquisto, schedulazioni: la data di consegna deve essere una data valida e non già passata',
     'PO','S_EKET','EINDT(*)',
     NULL,'Warning','EXISTENCE',TRUE,NOW()),

    ('CK225','Ordini di acquisto: la quantità di ogni posizione deve essere uguale alla somma delle sue schedulazioni',
     'PO','S_EKPO + S_EKET','MENGE / MENGE(*)',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK226','Classificazione materiali: in ogni file la chiave (colonne marcate k) deve essere univoca',
     'CLF','S_CLF_MAT_KSSK_HEAD / S_CLF_MAT_AUSP_CHAR / S_CLF_MAT_AUSP_NUM','colonne (k) del file',
     'File DM02A in ingresso (righe non caricate)','Error','EXISTENCE',TRUE,NOW()),

    ('CK212','Distinte base: la quantità di ogni componente deve essere diversa da zero',
     'BOM','S_BOM_ITEM','MENGE(*)',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    -- CROSS_TABLE — CK401-CK405 (CK401-CK404 is_active=FALSE come da DB locale)
    ('CK401','Vettori: ogni dato collegato deve riferirsi a un vettore presente nell''anagrafica del flusso',
     'BP','varie (tabelle secondarie 01-ZBP-Vettori)','LIFNR(k/*)',
     'S_SUPPL_GEN#ZBP_DatiGenerali','Error','CROSS_TABLE',FALSE,NOW()),

    ('CK402','Fornitori (06a e 05a): ogni dato collegato (banche, società, partner, …) deve riferirsi a un fornitore presente nell''anagrafica del flusso',
     'BP','varie (tabelle secondarie 06a-ZBP-Fornitori e 05a-ZBP-FornitoriCli)','LIFNR(k/*)',
     'S_SUPPL_GEN#ZBP_DatiGenerali / S_SUPPL_GEN#AddDatiGenerali','Error','CROSS_TABLE',FALSE,NOW()),

    ('CK403','Destinatari merci: ogni dato collegato deve riferirsi a un destinatario presente nell''anagrafica del flusso',
     'BP','varie (tabelle secondarie 02-ZDM-Clienti)','KUNNR(k/*)',
     'S_CUST_GEN#ZDM-DatiGenerali','Error','CROSS_TABLE',FALSE,NOW()),

    ('CK404','Clienti: ogni dato collegato deve riferirsi a un cliente presente nell''anagrafica del flusso',
     'BP','varie (tabelle secondarie 03-ZBP-Clienti)','KUNNR(k/*)',
     'S_CUST_GEN#ZBP-DatiGenerali','Error','CROSS_TABLE',FALSE,NOW()),

    ('CK405','Materiali: ogni dato collegato (divisioni, descrizioni, valorizzazione, …) deve riferirsi a un materiale presente nell''anagrafica materiali',
     'MAT','varie (tabelle secondarie archivio materiali)','PRODUCT(k/*)',
     'raw.S_MARA (PRODUCT(k/*))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK406','Distinte base: ogni posizione deve avere la testata della distinta (stesso materiale e divisione)',
     'BOM','S_BOM_ITEM','MATNR(k/*) + WERKS(k)',
     'raw.S_BOM_HEADER (MATNR(k/*)+WERKS(k))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK407','Info record acquisti: dati di acquisto, condizioni e scaglioni devono riferirsi a un info record presente nella testata',
     'PIR','S_EINE#INFORDATIACQ + S_SCALES#INFORSCALES + S_COND#INFORCOND','INFNR(k/*)',
     'raw.S_EINA#INFORMATFOR (INFNR(k/*))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK408','Cicli di lavoro: ogni dato collegato deve riferirsi a un ciclo presente tra le operazioni',
     'ROUTING','S_MAPL + S_GROUP + S_PLKO','PLNNR(k/*)',
     'raw.S_OPERATION (PLNNR(k/*))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK409','Fornitori: ogni fornitore deve avere i dati di società e quelli di organizzazione acquisti',
     'BP','S_SUPPL_COMPANY#ZBP_DatiSocieta + S_SUPPL_PURCHASING#ZBP_OrganAcq','LIFNR(k/*)',
     'raw.S_SUPPL_GEN#ZBP_DatiGenerali (LIFNR(k/*))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK410','Clienti: ogni cliente deve avere i dati di società e quelli di area vendite',
     'BP','S_CUST_COMPANY#ZBP-DatiSocieta + S_CUST_SALES_DATA#ZBP-DatiVendite','KUNNR(k/*)',
     'raw.S_CUST_GEN#ZBP-DatiGenerali (KUNNR(k/*))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK411','Destinatari merci: ogni destinatario deve avere il partner destinatario merci (WE)',
     'BP','S_CUST_SALES_PARTNER#ZDM-Partner','KUNNR(k/*) + PARVW(k/*)=WE',
     'raw.S_CUST_GEN#ZDM-DatiGenerali (KUNNR(k/*))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK412','Destinatari merci: ogni destinatario deve avere un ruolo Business Partner',
     'BP','S_ROLES#ZBP-RuoliDM','KUNNR(k/*) + BP_ROLE(k/*)',
     'raw.S_CUST_GEN#ZDM-DatiGenerali (KUNNR(k/*))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK413','Clienti: ogni cliente deve avere un ruolo Business Partner',
     'BP','S_ROLES#ZBP-RuoliClienti','KUNNR(k/*) + BP_ROLE(k/*)',
     'raw.S_CUST_GEN#ZBP-DatiGenerali (KUNNR(k/*))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK414','Clienti, partner: il destinatario merci (WE) deve essere indicato e già presente in SAP',
     'BP','S_CUST_SALES_PARTNER#ZBP-Partner','KUNN2(k) (PARVW=WE)',
     'ref.SAP_EXPORT_BUT000 (BU_SORT2)','Warning','CROSS_TABLE',TRUE,NOW()),

    ('CK415','Ordini di acquisto: testate, posizioni e schedulazioni devono essere complete e collegate tra loro',
     'PO','S_EKKO + S_EKPO + S_EKET','EBELN(k/*) + EBELP(k/*)',
     NULL,'Error','CROSS_TABLE',TRUE,NOW()),

    ('CK416','Clienti: società partner intercompany e conto di riconciliazione devono essere coerenti tra loro',
     'BP','S_CUST_GEN#ZBP-DatiGenerali + S_CUST_COMPANY#ZBP-DatiSocieta','VBUND + AKONT(*)',
     NULL,'Error','CROSS_TABLE',TRUE,NOW()),

    ('CK417','Fornitori: società partner intercompany e conto di riconciliazione devono essere coerenti tra loro',
     'BP','S_SUPPL_GEN#ZBP_DatiGenerali + S_SUPPL_COMPANY#ZBP_DatiSocieta/AddDatiSocieta','VBUND + AKONT(*)',
     NULL,'Error','CROSS_TABLE',TRUE,NOW()),
    ('CK418','Fornitori estesi da clienti (05a): l''IBAN del fornitore deve essere diverso da quelli già caricati con il cliente',
     'BP','S_SUPP_BANK#ZBP_AddAppoggioBanca','IBAN(k)',
     'S_CUST_BANK_DATA#ZBP-AppoggioBanca (prd, via REF_KUNNR)','Warning','CROSS_TABLE',TRUE,NOW()),
    ('CK419','Fornitori estesi da clienti (05a): l''identificativo fiscale del fornitore deve coincidere con quello del cliente (il file non viene esportato: vale quello del cliente)',
     'BP','S_SUPPL_TAXNUMBERS#ZBP_AddCodiciFisc','TAXTYPE / TAXNUM',
     'S_CUST_TAXNUMBERS#ZBP-CodiciFisc (prd, via REF_KUNNR)','Warning','CROSS_TABLE',TRUE,NOW()),
    ('CK420','Fornitori (06a e 05a), partner: il fornitore partner, se diverso dal fornitore stesso, deve essere già presente in SAP',
     'BP','S_SUPPL_PARTNER#ZBP_Partner / AddPartner','LIFN2(k)',
     'SAP_EXPORT_BUT000 (BU_SORT1)','Warning','CROSS_SOURCE',TRUE,NOW()),
    ('CK421','Info record acquisti: ogni scaglione deve avere la condizione di prezzo a cui si riferisce, con la stessa chiave (altrimenti SAP lo rifiuta)',
     'PIR','S_SCALES#INFORSCALES','INFNR, EKORG, ESOKZ, WERKS, KOPOS, COND_TYPE, VALID_FROM, VALID_TO',
     'raw.S_COND#INFORCOND (stessa chiave)','Error','CROSS_TABLE',TRUE,NOW()),
    ('CK422','Partner dei clienti: ogni partner deve indicare a chi si riferisce (cliente, fornitore, persona o interlocutore)',
     'BP','S_CUST_SALES_PARTNER#ZBP-Partner','KUNN2(k) / LIFNR(k) / PERNR(k) / PARNR(k)',
     NULL,'Warning','EXISTENCE',TRUE,NOW()),
    ('CK423','Partner dei clienti con funzione RA o ZA: il fornitore indicato deve essere già presente in SAP',
     'BP','S_CUST_SALES_PARTNER#ZBP-Partner','KUNN2(k) (PARVW = RA / ZA)',
     'SAP_EXPORT_BUT000 (BU_SORT1)','Warning','CROSS_SOURCE',TRUE,NOW()),
    ('CK424','Fornitori estesi da clienti (05a): il cliente di riferimento deve essere già presente in SAP',
     'BP','S_SUPPL_GEN#AddDatiGenerali','REF_KUNNR',
     'SAP_EXPORT_BUT000 (BU_SORT2)','Warning','CROSS_SOURCE',TRUE,NOW()),
    ('CK425','Interlocutori, dati aggiuntivi e gestione credito dei clienti (03b, 07a): il cliente deve essere già presente in SAP',
     'BP','S_CUST_GEN#AddDatiGenerali / S_CUST_CONT#ZBP-AddInterlocutore / S_UKM_PROFILE / S_UKM_SEGMENT','KUNNR(k/*)',
     'SAP_EXPORT_BUT000 (BU_SORT2)','Warning','CROSS_SOURCE',TRUE,NOW()),
    ('CK426','Interlocutori e dati aggiuntivi dei clienti (03b): il codice deve essere un cliente e non solo un destinatario merci',
     'BP','S_CUST_GEN#AddDatiGenerali / S_CUST_CONT#ZBP-AddInterlocutore','KUNNR(k/*)',
     'S_CUST_GEN#ZBP-DatiGenerali / S_CUST_GEN#ZDM-DatiGenerali','Warning','CROSS_TABLE',TRUE,NOW()),
    ('CK427','Fornitori destinatari merci (02b): ogni fornitore deve avere un ruolo Business Partner',
     'BP','S_ROLES#ZDM_RuoliFornitori','LIFNR(k/*) + BP_ROLE(k/*)',
     'raw.S_SUPPL_GEN#ZDM_DatiGenerali (LIFNR(k/*))','Error','CROSS_TABLE',TRUE,NOW()),

    ('CK428','Distinte base: un componente non deve comparire più volte nella stessa distinta (posizioni diverse)',
     'BOM','S_BOM_ITEM','MATNR(k/*) + WERKS(k) + STLAN(k/*) + STLAL(k/*) + IDNRK',
     'raw.S_BOM_ITEM (prima posizione del componente)','Error','CROSS_TABLE',TRUE,NOW()),

    -- CROSS_SOURCE — CK501-CK506
    ('CK501','Materiali prodotti internamente o misti: deve esistere la distinta base (esclusi i materiali in stato 01 e 08)',
     'MAT','S_MARC','BESKZ',
     'S_BOM_HEADER (MATNR)','Warning','CROSS_SOURCE',TRUE,NOW()),

    ('CK502','Materiali prodotti internamente o misti: deve esistere il ciclo di lavoro standard (esclusi i materiali in stato 01 e 08)',
     'MAT','S_MARC','BESKZ',
     'S_MAPL (MATNR + WERKS_MAT + PLNAL)','Warning','CROSS_SOURCE',TRUE,NOW()),

    ('CK503','Materiali acquistati: deve esistere l''info record di acquisto',
     'MAT','S_MARC','BESKZ + SOBSL',
     'S_EINA#INFORMATFOR (MATNR)','Warning','CROSS_SOURCE',TRUE,NOW()),

    ('CK504','Materiali, dati di divisione: il materiale deve essere presente in A2F per la stessa divisione (IT11 in A2F_BO, IT12 in A2F_FA)',
     'MAT','S_MARC','PRODUCT(k/*) + WERKS(k/*)',
     'A2F_BO / A2F_FA (CODART)','Warning','CROSS_SOURCE',TRUE,NOW()),

    ('CK505','Distinte base: ogni componente deve essere esteso alla divisione della distinta nell''anagrafica materiali',
     'BOM','S_BOM_ITEM','IDNRK + WERKS(k)',
     'raw.S_MARC (PRODUCT(k/*) + WERKS(k/*))','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK506','Codici doganali: il materiale deve essere esteso alla divisione indicata nell''anagrafica materiali dello stesso caricamento',
     'MAT','S_MARITC','MATNR(k/*) + PLANT(k/*)',
     'raw.S_MARC (PRODUCT(k/*) + WERKS(k/*))','Warning','CROSS_SOURCE',TRUE,NOW()),

    ('CK509','Prezzi piani di consegna (ZPPC, file BO): il cliente deve essere in anagrafica e il materiale deve avere i dati di vendita',
     'PRICE','BO-ZPPC-PrezziPianiConsegna','CUSTOMER-MATERIAL',
     'S_CUST_GEN#ZBP-DatiGenerali + S_MVKE','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK510','Prezzi piani di consegna (ZPPC, file FA): il cliente deve essere in anagrafica e il materiale deve avere i dati di vendita',
     'PRICE','FA-ZPPC-PrezziPianiConsegna','CUSTOMER-MATERIAL',
     'S_CUST_GEN#ZBP-DatiGenerali + S_MVKE','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK511','Codici doganali: il materiale deve essere presente nell''anagrafica materiali dello stesso caricamento',
     'MAT','S_MARITC','MATNR(k/*)',
     'raw.S_MARA (PRODUCT(k/*))','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK512','Info record acquisti: il materiale deve essere nell''anagrafica materiali e il fornitore nell''anagrafica fornitori',
     'PIR','S_EINA#INFORMATFOR','MATNR + LIFNR(*)',
     'raw.S_MARA (PRODUCT(k/*)) + raw.S_SUPPL_GEN#ZBP_DatiGenerali / AddDatiGenerali','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK513','Cicli di lavoro: il materiale deve essere esteso alla divisione del ciclo nell''anagrafica materiali',
     'ROUTING','S_MAPL','MATNR(k/*) + WERKS_MAT(k/*)',
     'raw.S_MARC (PRODUCT(k/*)+WERKS(k/*))','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK514','Cicli di lavoro: il materiale del ciclo deve avere una distinta base nella stessa divisione',
     'ROUTING','S_MAPL','MATNR(k/*) + WERKS_MAT(k/*)',
     'raw.S_BOM_HEADER (MATNR(k/*)+WERKS(k))','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK515', 'Info record acquisti: il materiale deve avere il gruppo acquisti nei dati di divisione',
     'MAT', 'S_EINA#INFORMATFOR', 'MATNR',
     'raw.S_MARC (PRODUCT(k/*))', 'Error', 'CROSS_SOURCE',TRUE,NOW()),

    ('CK516','Info record acquisti, dati di acquisto: tempo di consegna assente sia nell''info record sia nel materiale; nel file per SAP viene impostato 999, da correggere in SAP',
     'PIR','S_EINE#INFORDATIACQ','APLFZ',
     'ref.SAP_EXPORT_MARC (PLIFZ), se assente raw.S_MARC, via S_EINA#INFORMATFOR (MATNR)','Warning','CROSS_SOURCE',TRUE,NOW()),

    ('CK517','Info record acquisti: lo stesso materiale non deve comparire in più info record',
     'PIR','S_EINA#INFORMATFOR','MATNR',
     NULL,'Error','DUPLICATE',TRUE,NOW()),

    ('CK518','Interlocutori e punti di scarico dei clienti: il cliente deve essere presente in anagrafica clienti o destinatari merci',
     'BP','S_CUST_GEN#AddDatiGenerali + S_CUST_CONT#ZBP-AddInterlocutore + S_UNL_POINT#ZBP-AddPuntoScarico','KUNNR(k/*)',
     'S_CUST_GEN#ZBP-DatiGenerali / ZDM-DatiGenerali','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK519','Gestione credito dei clienti (rischio e fido): il cliente deve essere presente in anagrafica clienti o destinatari merci',
     'BP','S_UKM_PROFILE#ZBP-Rischio + S_UKM_SEGMENT#ZBP-Fido','KUNNR(k/*)',
     'S_CUST_GEN#ZBP-DatiGenerali / ZDM-DatiGenerali','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK520','Ordini di acquisto, posizioni: il materiale deve essere nell''anagrafica materiali ed esteso alla divisione dell''ordine',
     'PO','S_EKPO','MATNR + WERKS',
     'S_MARA (PRODUCT) / S_MARC (PRODUCT+WERKS)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK521','Ordini di acquisto, posizioni: l''unità di misura deve essere l''unità base del materiale o una sua unità alternativa',
     'PO','S_EKPO','MEINS',
     'S_MARA (MEINS) / S_MARM (MEINH)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK522','Ordini di acquisto, posizioni: il materiale non deve essere obsoleto (stato 07) o incompleto (stato 08)',
     'PO','S_EKPO','MATNR',
     'S_MARA (MSTAE)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK523','Ordini di acquisto, posizioni: il materiale deve avere la descrizione nella lingua del fornitore, se diversa dall''italiano',
     'PO','S_EKPO + S_EKKO','MATNR + VERKF',
     'S_SUPPL_GEN#ZBP_DatiGenerali (LANGU_CORR) / S_MAKT (SPRAS, MAKTX)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK524','Ordini di acquisto: il fornitore deve essere presente nell''anagrafica fornitori (anche fornitori estesi da clienti 05a)',
     'PO','S_EKKO','VERKF',
     'S_SUPPL_GEN#ZBP_DatiGenerali / S_SUPPL_GEN#AddDatiGenerali (LIFNR)','Error','CROSS_SOURCE',TRUE,NOW()),
    ('CK525','Codici doganali: il materiale deve essere già migrato in SAP nella divisione indicata',
     'MAT','S_MARITC','MATNR(k/*) + PLANT(k/*)',
     'SAP_EXPORT_MARC (MATNR + WERKS)','Warning','CROSS_SOURCE',TRUE,NOW()),
    ('CK526','Info record acquisti: il fornitore deve essere già presente in SAP come Business Partner ZBP o ZIC',
     'PIR','S_EINA#INFORMATFOR','LIFNR(*)',
     'SAP_EXPORT_BUT000 (BP ZBP/ZIC: BU_SORT1 / REF_KUNNR e BU_SORT2)','Warning','CROSS_SOURCE',TRUE,NOW()),
    ('CK527','Distinte base: il materiale padre e ogni componente devono essere già migrati in SAP nella divisione della distinta',
     'BOM','S_BOM_HEADER / S_BOM_ITEM','MATNR(k/*) / IDNRK + WERKS(k)',
     'SAP_EXPORT_MARC (MATNR + WERKS)','Error','CROSS_SOURCE',TRUE,NOW()),
    ('CK528','Info record acquisti: il materiale deve essere già migrato in SAP',
     'PIR','S_EINA#INFORMATFOR','MATNR',
     'SAP_EXPORT_MARC (MATNR)','Warning','CROSS_SOURCE',TRUE,NOW()),
    ('CK529','Ordini di acquisto, posizioni: il materiale deve essere già migrato in SAP nella divisione dell''ordine',
     'PO','S_EKPO','MATNR + WERKS',
     'SAP_EXPORT_MARC (MATNR + WERKS)','Warning','CROSS_SOURCE',TRUE,NOW()),
    ('CK530','Cicli di lavoro: il materiale deve essere già migrato in SAP nella divisione del ciclo',
     'ROUTING','S_MAPL','MATNR(k/*) + WERKS_MAT(k/*)',
     'SAP_EXPORT_MARC (MATNR + WERKS)','Warning','CROSS_SOURCE',TRUE,NOW()),
    ('CK531','Info record cliente-materiale: il materiale deve essere già migrato in SAP',
     'CMIR','S_CUSTMAT#INFORMATFOR','MATERIAL(k/*) (+ PLANT)',
     'SAP_EXPORT_MARC (MATNR + WERKS)','Error','CROSS_SOURCE',TRUE,NOW()),
    ('CK532','Info record cliente-materiale: l''organizzazione commerciale e il canale devono essere tra le aree di vendita del cliente',
     'CMIR','S_CUSTMAT#INFORMATFOR','SALESORGANIZATION(k/*) + DISTRIBUTIONCHANNEL(k/*)',
     'S_CUST_SALES_DATA ZBP/ZDM (KUNNR+VKORG+VTWEG), cliente da SAP_EXPORT_BUT000 (BU_SORT2)','Error','CROSS_SOURCE',TRUE,NOW()),
    ('CK533','Info record cliente-materiale: l''organizzazione commerciale e il canale devono essere tra i dati di vendita del materiale',
     'CMIR','S_CUSTMAT#INFORMATFOR','SALESORGANIZATION(k/*) + DISTRIBUTIONCHANNEL(k/*)',
     'SAP_EXPORT_MVKE (MATNR + VKORG + VTWEG) se caricata, altrimenti raw.S_MVKE','Error','CROSS_SOURCE',TRUE,NOW()),
    ('CK534','Info record cliente-materiale: il cliente deve essere già presente in SAP (codice BP o chiave di ricerca)',
     'CMIR','S_CUSTMAT#INFORMATFOR','CUSTOMER(k/*)',
     'SAP_EXPORT_BUT000 (PARTNER, poi BU_SORT2, poi BU_SORT1)','Error','CROSS_SOURCE',TRUE,NOW()),
    ('CK535','Info record cliente-materiale: la chiave (organizzazione commerciale, canale, cliente, materiale) deve essere univoca nel file',
     'CMIR','S_CUSTMAT#INFORMATFOR','SALESORGANIZATION(k/*) + DISTRIBUTIONCHANNEL(k/*) + CUSTOMER(k/*) + MATERIAL(k/*)',
     'File DM08 in ingresso (righe non caricate); SAP_EXPORT_KNMT','Error','DUPLICATE',TRUE,NOW()),
    ('CK536','Ordini di acquisto, imputazioni: il centro di costo KOSTL (DBCOGE) deve avere la trascodifica SAP per la divisione della posizione',
     'PO','S_EKKN','KOSTL + S_EKPO.WERKS',
     'SAP_TRASCO_CDC (COD_DBCOGE + DIV -> COD_SAP_DEF)','Error','CROSS_SOURCE',TRUE,NOW()),
    ('CK537','Cicli di lavoro, operazioni: il centro di lavoro deve esistere in SAP nella divisione indicata',
     'ROUTING','S_OPERATION / S_OPERATION_STG','WORK_CNTR + WERKS_WORK_CNTR',
     'SAP_EXPORT_CRHD (ARBPL + WERKS); file ERP dopo la trascodifica SAP_TRASCO_CDLAV','Error','SAP_REF',TRUE,NOW()),

    ('CK538','Contratti di acquisto, posizioni: il materiale non deve essere in stato 07 o 08 in SAP nella divisione',
     'CONTR','S_EKPO#CONTRATTI','MATNR + WERKS',
     'SAP_EXPORT_MARC (MATNR + WERKS, MMSTA)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK539','Classificazione materiali: il materiale deve essere già migrato in SAP',
     'CLF','S_CLF_MAT_KSSK_HEAD / S_CLF_MAT_AUSP_CHAR / S_CLF_MAT_AUSP_NUM','PRODUCT(k/*)',
     'SAP_EXPORT_MARC (MATNR)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK540','Classificazione materiali: il cliente della caratteristica TG_CODCLIENTE deve essere valorizzato e avere un BP in SAP',
     'CLF','S_CLF_MAT_AUSP_CHAR','VALUE_CHAR (CHARACT = TG_CODCLIENTE)',
     'SAP_EXPORT_BUT000 (BU_SORT2 -> PARTNER)','Error','SAP_REF',TRUE,NOW()),

    ('CK541','Listini di vendita: il materiale deve essere già migrato in SAP',
     'PRICE','ZPLT_BO / ZPLT_FA (EUR e USD)','Material',
     'SAP_EXPORT_MARA (MATNR)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK542','Listini di vendita: l''area vendite del prezzo deve essere aperta per il materiale in SAP',
     'PRICE','ZPLT_BO / ZPLT_FA (EUR e USD)','SalesOrganization + DistributionChannel + Material',
     'SAP_EXPORT_MVKE (MATNR + VKORG + VTWEG)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK543','Listini di vendita: l''unità di misura del prezzo deve essere l''unità base del materiale in SAP',
     'PRICE','ZPLT_BO / ZPLT_FA (EUR e USD)','ConditionQuantityUnit',
     'SAP_EXPORT_MARA (MEINS; ST = PZ, L = LT)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK544','Listini di vendita: l''importo del prezzo deve essere maggiore di zero',
     'PRICE','ZPLT_BO / ZPLT_FA (EUR e USD)','ConditionRateValueText',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK545','Listini di vendita: lo stesso prezzo presente nei listini di Bologna e di Faenza deve avere lo stesso importo',
     'PRICE','ZPLT_BO / ZPLT_FA (EUR e USD)','ConditionType + SalesOrganization + DistributionChannel + Material',
     'altri listini (ConditionRateValueText)','Warning','CROSS_TABLE',TRUE,NOW()),

    ('CK546','Sconti cliente: il conto cliente o il destinatario merci deve essere valorizzato e avere un BP in SAP',
     'PRICE','ZSPT_BO / ZSPT_FA','Customer / ShipToParty',
     'SAP_EXPORT_BUT000 (BU_SORT2)','Error','SAP_REF',TRUE,NOW()),

    ('CK547','Sconti cliente: lo stesso sconto presente nei file di Bologna e di Faenza deve avere lo stesso valore',
     'PRICE','ZSPT_BO / ZSPT_FA','ConditionType + SalesOrganization + DistributionChannel + ShipToParty + Customer',
     'altri file di sconti','Warning','CROSS_TABLE',TRUE,NOW()),

    ('CK548','Sconti cliente: il valore dello sconto deve essere numerico e negativo',
     'PRICE','ZSPT_BO / ZSPT_FA','ConditionRateValueUnit (importo, intestazione senza ETag)',
     NULL,'Warning','FORMAT',TRUE,NOW()),

    ('CK549','Sconti ZSPG / ZSPP: il conto cliente o il destinatario merci deve essere valorizzato e avere un BP in SAP',
     'PRICE','ZSPG_ZSPP_BO / ZSPG_ZSPP_FA','Customer / ShipToParty',
     'SAP_EXPORT_BUT000 (BU_SORT2)','Error','SAP_REF',TRUE,NOW()),

    ('CK550','Sconti ZSPP (cliente / materiale): il materiale deve avere in SAP l''area vendite della condizione',
     'PRICE','ZSPG_ZSPP_BO / ZSPG_ZSPP_FA','Material + SalesOrganization + DistributionChannel',
     'SAP_EXPORT_MVKE (MATNR + VKORG + VTWEG)','Error','SAP_REF',TRUE,NOW()),

    ('CK551','Sconti ZSPG (cliente / gruppo prezzi materiale): il gruppo prezzi deve esistere in SAP',
     'PRICE','ZSPG_ZSPP_BO / ZSPG_ZSPP_FA','MaterialPricingGroup',
     'SAP_EXPORT_T178 (KONDM)','Error','SAP_REF',TRUE,NOW()),

    ('CK552','Sconti ZSPG / ZSPP: lo sconto (e i suoi scaglioni) deve essere numerico e non positivo',
     'PRICE','ZSPG_ZSPP_BO / ZSPG_ZSPP_FA','ConditionRateValueText / ConditionScaleRateValue',
     NULL,'Warning','FORMAT',TRUE,NOW()),

    ('CK553','Sconti ZSPG / ZSPP: la stessa condizione presente nei file di Bologna e di Faenza deve avere lo stesso valore',
     'PRICE','ZSPG_ZSPP_BO / ZSPG_ZSPP_FA','ConditionType + area vendite + ShipToParty / Customer + MaterialPricingGroup / Material',
     'altri file ZSPG / ZSPP','Warning','CROSS_TABLE',TRUE,NOW()),

    ('CK554','Prezzi cliente ZPPC: il conto cliente o il destinatario merci deve essere valorizzato e avere un BP in SAP',
     'PRICE','ZPPC_BO / ZPPC_FA','Customer / ShipToParty',
     'SAP_EXPORT_BUT000 (BU_SORT2)','Error','SAP_REF',TRUE,NOW()),

    ('CK555','Prezzi cliente ZPPC: il materiale deve essere già migrato in SAP',
     'PRICE','ZPPC_BO / ZPPC_FA','Material',
     'SAP_EXPORT_MARA (MATNR)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK556','Prezzi cliente ZPPC: il materiale deve avere in SAP l''area vendite della condizione',
     'PRICE','ZPPC_BO / ZPPC_FA','Material + SalesOrganization + DistributionChannel',
     'SAP_EXPORT_MVKE (MATNR + VKORG + VTWEG)','Error','SAP_REF',TRUE,NOW()),

    ('CK557','Prezzi cliente ZPPC: il prezzo deve essere maggiore di zero e quello degli scaglioni non negativo',
     'PRICE','ZPPC_BO / ZPPC_FA','ConditionRateValueUnit (prezzo, intestazione senza ETag) / scaglioni',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK558','Prezzi cliente ZPPC: il prezzo di uno scaglione non deve essere zero',
     'PRICE','ZPPC_BO / ZPPC_FA','ConditionScaleRateValue (ultima colonna, intestazione senza ETag)',
     NULL,'Warning','FORMAT',TRUE,NOW()),

    ('CK559','Prezzi cliente ZPPC: la stessa condizione presente nei file di Bologna e di Faenza deve avere gli stessi valori',
     'PRICE','ZPPC_BO / ZPPC_FA','ConditionType + area vendite + ShipToParty / Customer + Material',
     'altri file ZPPC (prezzo e scaglioni)','Warning','CROSS_TABLE',TRUE,NOW()),

    ('CK560','Ordini di vendita: ordini, posizioni, prezzi, schedulazioni e partner devono essere completi e collegati tra loro',
     'SO','S_VBAK + S_VBAP + S_VBAP_COND + S_VBEP + S_VBPA','VBELN(k/*) + POSNR(k)',
     NULL,'Error','CROSS_TABLE',TRUE,NOW()),

    ('CK561','Ordini di vendita: committente, destinatario merci, destinatario fattura e pagatore devono avere un BP in SAP',
     'SO','S_VBPA','KUNNR(k/*)',
     'SAP_EXPORT_BUT000 (BU_SORT2)','Error','SAP_REF',TRUE,NOW()),

    ('CK562','Ordini di vendita: il vettore deve avere un BP in SAP',
     'SO','S_VBPA','KUNNR(k/*) con PARVW(k/*) = SP',
     'SAP_EXPORT_BUT000 (BU_SORT1)','Error','SAP_REF',TRUE,NOW()),

    ('CK563','Ordini di vendita: il materiale deve essere già migrato in SAP nella divisione della posizione',
     'SO','S_VBAP','MATNR(*) + WERKS',
     'SAP_EXPORT_MARC (MATNR + WERKS)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK564','Ordini di vendita: il materiale deve avere in SAP l''area vendite dell''ordine',
     'SO','S_VBAP','MATNR(*) + VKORG(*) + VTWEG(*)',
     'SAP_EXPORT_MVKE (MATNR + VKORG + VTWEG)','Error','SAP_REF',TRUE,NOW()),

    ('CK565','Ordini di vendita: il materiale non deve essere obsoleto (stato 07) o incompleto (stato 08) nell''area vendite dell''ordine',
     'SO','S_VBAP','MATNR(*) + VKORG(*) + VTWEG(*)',
     'SAP_EXPORT_MVKE (VMSTA)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK566','Ordini di vendita: la data di consegna deve essere una data valida e non già passata',
     'SO','S_VBEP','ETDAT',
     NULL,'Warning','EXISTENCE',TRUE,NOW()),

    ('CK567','Ordini di vendita: prezzo e quantità devono essere numerici e maggiori di zero',
     'SO','S_VBAP_COND + S_VBEP','KBETR / WMENG(*)',
     NULL,'Error','EXISTENCE',TRUE,NOW()),

    ('CK568','Origine preferenziale: il fornitore deve avere un BP in SAP',
     'PIR','ORIGINE_MERCI_2026_2027_ENTRATE_2025','COD_FORN',
     'SAP_EXPORT_BUT000 (BU_SORT1)','Error','SAP_REF',TRUE,NOW()),

    ('CK569','Origine preferenziale: il materiale deve avere un info record acquisti in SAP',
     'PIR','ORIGINE_MERCI_2026_2027_ENTRATE_2025','CODMAT',
     'SAP_EXPORT_EINA (MATNR)','Error','SAP_REF',TRUE,NOW()),

    ('CK570','Origine preferenziale: la coppia fornitore e materiale deve avere un info record acquisti in SAP',
     'PIR','ORIGINE_MERCI_2026_2027_ENTRATE_2025','COD_FORN + CODMAT',
     'SAP_EXPORT_EINA (LIFNR + MATNR)','Error','SAP_REF',TRUE,NOW()),

    ('CK571','Origine preferenziale: il paese di origine deve essere un codice paese SAP e la scadenza una data valida',
     'PIR','ORIGINE_MERCI_2026_2027_ENTRATE_2025','PAESE_DI_ORIGNE / SCADENZA_VALIDITA''',
     'SAP_EXPORT_T005S (LAND1)','Warning','SAP_REF',TRUE,NOW()),

    ('CK572','Origine preferenziale: una sola riga per info record acquisti (fornitore e materiale)',
     'PIR','ORIGINE_MERCI_2026_2027_ENTRATE_2025','COD_FORN + CODMAT',
     NULL,'Warning','DUPLICATE',TRUE,NOW()),

    ('CK573','Giacenze fisiche: l''ubicazione di magazzino deve esistere in SAP',
     'STK','UBICAZIONI-B + UBICAZIONI-F','LGPLA',
     'SAP_EXPORT_LAGP (LGNUM + LGPLA)','Error','SAP_REF',TRUE,NOW()),

    ('CK574','Giacenze fisiche: se la partita è indicata il materiale deve essere gestito a partita',
     'STK','UBICAZIONI-B + UBICAZIONI-F','BATCH + MATNR',
     'SAP_EXPORT_MARC (MATNR + WERKS, XCHPF)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK575','Giacenze fisiche: se il materiale è gestito a partita la partita deve essere indicata',
     'STK','UBICAZIONI-B + UBICAZIONI-F','BATCH + MATNR',
     'SAP_EXPORT_MARC (MATNR + WERKS, XCHPF)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK576','Giacenze logiche: il materiale deve essere già migrato in SAP nella divisione',
     'STK','S_MARD#LOGICO','MATNR(*) + WERKS(*)',
     'SAP_EXPORT_MARC (MATNR + WERKS)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK577','Giacenze logiche: se la partita è indicata il materiale deve essere gestito a partita',
     'STK','S_MARD#LOGICO','CHARG + MATNR(*)',
     'SAP_EXPORT_MARC (MATNR + WERKS, XCHPF)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK578','Giacenze logiche: il fornitore deve avere un BP in SAP',
     'STK','S_MARD#LOGICO','LIFNR',
     'SAP_EXPORT_BUT000 (BU_SORT1)','Error','SAP_REF',TRUE,NOW()),

    ('CK579','Giacenze logiche: se il materiale è gestito a partita la partita deve essere indicata',
     'STK','S_MARD#LOGICO','CHARG + MATNR(*)',
     'SAP_EXPORT_MARC (MATNR + WERKS, XCHPF)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK580','Giacenze fisiche: il materiale deve essere già migrato in SAP nella divisione',
     'STK','UBICAZIONI-B + UBICAZIONI-F','MATNR',
     'SAP_EXPORT_MARC (MATNR + WERKS)','Error','CROSS_SOURCE',TRUE,NOW()),

    ('CK581','Materiali: la descrizione non deve superare i 40 caratteri (limite SAP), anche quelle aggiunte da S_MAKT_STG',
     'MAT','S_MAKT + S_MAKT_STG','MAKTX(*)',
     NULL,'Error','FORMAT',TRUE,NOW()),

    ('CK582','Ordini di vendita: la condizione di pagamento è obbligatoria e deve esistere in SAP',
     'SO','S_VBAK','ZTERM',
     'ref.SAP_EXPORT_T052 (ZTERM)','Error','SAP_REF',TRUE,NOW()),

    ('CK583','Ordini di vendita: se il committente è un destinatario merci (BP del gruppo ZDM) deve avere un solo cliente collegato in SAP',
     'SO','S_VBPA','KUNNR (AG)',
     'SAP_EXPORT_BUT000 (BU_SORT2, BU_GROUP) + SAP_EXPORT_KNVP (KUNNR, PARVW WE, KUNN2)','Error','SAP_REF',TRUE,NOW()),

    -- EXT_REF — CK801-CK804 (mancanti nella versione precedente)
    ('CK801','Clienti e destinatari merci: la partita IVA UE o britannica deve risultare valida (verifica online VIES / HMRC)',
     'BP','S_CUST_TAXNUMBERS#ZBP-CodiciFisc + S_CUST_TAXNUMBERS#ZDM-CodiciFisc','TAXNUM(*)',
     'VIES (ec.europa.eu) | HMRC API v2 (api.service.hmrc.gov.uk)','Error','EXT_REF',FALSE,NOW()),

    ('CK802','Clienti e destinatari merci: riepilogo della verifica online delle partite IVA (CK801)',
     'BP','stg.check_vat_vies','check_status',
     'stg.check_vat_vies (output CK801)','Error','EXT_REF',FALSE,NOW()),

    ('CK803','Fornitori: la partita IVA UE o britannica deve risultare valida (verifica online VIES / HMRC)',
     'BP','S_SUPPL_TAXNUMBERS#ZBP_CodiciFisc','TAXNUM(*)',
     'VIES (ec.europa.eu) | HMRC API v2 (api.service.hmrc.gov.uk)','Error','EXT_REF',TRUE,NOW()),

    ('CK804','Fornitori: riepilogo della verifica online delle partite IVA (CK803)',
     'BP','stg.check_vat_vies','check_status',
     'stg.check_vat_vies (output CK803)','Error','EXT_REF',TRUE,NOW())

ON CONFLICT (check_id) DO UPDATE SET
    check_desc   = EXCLUDED.check_desc,
    category     = EXCLUDED.category,
    target_table = EXCLUDED.target_table,
    target_field = EXCLUDED.target_field,
    ref_table    = EXCLUDED.ref_table,
    severity     = EXCLUDED.severity,
    check_type   = EXCLUDED.check_type,
    updated_at   = NOW()
;

-- Check eliminati: rimossi anche dai cataloghi già esistenti (es. VPS),
-- dove l'INSERT ... ON CONFLICT da solo non li toglierebbe.
--   CK202, CK204: duplicati codice fiscale solo fornitori / solo clienti,
--                 sostituiti da CK207 (identità fiscale fornitori + clienti).
--   CK029: condizione di pagamento fornitori (ZTERM1 in T052), doppione di CK006.
--   CK507, CK508: cliente degli sconti ZSPT nelle anagrafiche dell'ERP (vecchio formato dei file),
--                 sostituiti da CK546 (cliente con BP in SAP_EXPORT_BUT000).
DELETE FROM stg.check_catalog WHERE check_id IN ('CK202', 'CK204', 'CK029', 'CK507', 'CK508');

-- Check con esclusione dall'output implementata e valore di default del flag (riscritti a
-- ogni run, poi setup.apply_check_states applica le scelte dell'utente). Per i nuovi check
-- il default è disattivato; quelli qui sotto escludevano già i record prima del flag.
--   CK034/CK506/CK511/CK525  codici doganali S_MARITC        (prd.export_maritc_zip)
--   CK051/CK052/CK402/CK418/CK420  fornitori               (prd.export_suppliers_zip)
--   CK047/CK055/CK214/CK804  banche e P.IVA fornitori       (prd.merge_banche_fornitori, merge P.IVA)
--   CK048/CK056/CK213/CK802  banche e P.IVA clienti / DM    (prd.merge_banche_clienti, merge P.IVA)
--   CK220/CK404              clienti                        (prd.export_clienti_zip)
--   CK403                    destinatari merci              (prd.export_dest_merci_zip)
--   CK526                    info record acquisti           (prd.export_inforecord_zip)
--   CK518/CK519/CK425/CK426      interlocutori e credito clienti (prd.export_clienti_add_zip)
--   CK422/CK423              partner clienti                (prd.export_clienti_zip)
--   CK421                    scaglioni info record          (prd.export_inforecord_zip)
--   CK424                    fornitori 05a                  (prd.export_suppliers_zip)
--   CK531-CK535              info record cliente-materiale  (prd.export_custmat_zip)
--   CK527 distinte base (prd.export_bom_zip), CK528 info record (prd.export_inforecord_zip) e
--   CK537 cicli di lavoro (prd.export_cicli_lavoro_zip: escluso l'intero ciclo alternativo
--   PLNNR + PLNAL in tutti i file e il gruppo se non ne restano altri), CK016 tipo materiale
--   (prd.export_materiali_zip) e CK505 componenti delle distinte (prd.export_bom_zip, esclusa
--   l'intera distinta): supportati, default disattivato.
--   CK406 posizioni delle distinte senza testata e CK428 componenti ripetuti nella distinta
--   (esclusa la posizione duplicata, resta la prima) (prd.export_bom_zip): default attivato.
--   CK538 posizioni dei contratti con materiale in stato 07/08 in SAP (prd.export_contratti_zip,
--   righe di S_EKPO, S_EKKN e ZS_SCALES della posizione): default attivato.
--   CK226 chiavi duplicate e CK539 materiali non in SAP della classificazione materiali
--   (prd.export_clasmat_zip; CK539 esclude il materiale da tutti e tre i file): default attivato.
--   CK541 materiale non in SAP, CK542 area vendite non aperta, CK543 unità di misura e CK544
--   importo non maggiore di zero dei listini di vendita (prd.export_listini_zip): default attivato.
--   CK554 cliente senza BP, CK555 materiale non in SAP, CK556 area vendite non aperta e CK557 prezzo
--   non maggiore di zero dei prezzi cliente ZPPC (prd.export_prezzi_cliente_zip): default attivato.
--   CK558 scaglioni ZPPC con prezzo zero (esclusa solo la riga dello scaglione): default attivato.
--   CK560-CK565, CK567, CK582 e CK583 ordini di vendita (prd.export_ordini_vendita_zip): CK561, CK582 e CK583 escludono
--   l'ordine intero,
--   CK562 solo la riga del vettore, gli altri la posizione (o l'ordine senza posizioni): default attivato.
--   CK568 fornitore senza BP, CK569 materiale e CK570 coppia senza info record dell'origine preferenziale
--   (prd.export_origine_inforecord_xlsx): default attivato.
--   CK573 ubicazione non in SAP, CK574 partita di un materiale non gestito a partita, CK575 partita mancante
--   e CK580 materiale non in SAP delle giacenze fisiche (prd.export_stock_fisico_zip): default attivato.
--   CK576 materiale non in SAP, CK577 partita di un materiale non gestito a partita, CK578 fornitore senza BP e
--   CK579 partita mancante delle giacenze logiche (prd.export_stock_logico_zip): default attivato.
--   CK581 descrizione del materiale oltre 40 caratteri (prd.export_materiali_zip, esclusa solo la riga di
--   S_MAKT): default attivato.
--   CK520 materiale non nell'anagrafica dell'ERP e CK529 materiale non in SAP degli ordini di acquisto
--   (prd.export_ordini_acquisto_zip: posizione con le righe collegate, ordine senza posizioni): default attivato.
UPDATE stg.check_catalog
SET exclude_supported = check_id IN (
        'CK034', 'CK506', 'CK511', 'CK525',
        'CK051', 'CK052', 'CK402', 'CK418', 'CK420',
        'CK047', 'CK055', 'CK214', 'CK804',
        'CK048', 'CK056', 'CK213', 'CK802',
        'CK220', 'CK404', 'CK403', 'CK526',
        'CK518', 'CK519', 'CK422', 'CK423', 'CK424', 'CK425', 'CK426', 'CK421',
        'CK527', 'CK528', 'CK531', 'CK532', 'CK533', 'CK534', 'CK535', 'CK537', 'CK016', 'CK505',
        'CK406', 'CK428', 'CK538', 'CK226', 'CK539', 'CK541', 'CK542', 'CK543', 'CK544', 'CK548',
        'CK549', 'CK550', 'CK551', 'CK552', 'CK554', 'CK555', 'CK556', 'CK557', 'CK558',
        'CK560', 'CK561', 'CK562', 'CK563', 'CK564', 'CK565', 'CK567',
        'CK568', 'CK569', 'CK570', 'CK573', 'CK574', 'CK575',
        'CK576', 'CK577', 'CK578', 'CK579', 'CK580', 'CK581', 'CK582', 'CK583', 'CK520', 'CK529'),
    exclude_output = check_id IN (
        'CK034', 'CK506', 'CK511', 'CK525',
        'CK051', 'CK052', 'CK402', 'CK418', 'CK420',
        'CK047', 'CK055', 'CK214', 'CK804',
        'CK048', 'CK056', 'CK213', 'CK802',
        'CK220', 'CK404', 'CK403', 'CK526',
        'CK518', 'CK519', 'CK422', 'CK423', 'CK424', 'CK425', 'CK426', 'CK421',
        'CK531', 'CK532', 'CK533', 'CK534', 'CK535', 'CK406', 'CK428', 'CK538', 'CK226', 'CK539',
        'CK541', 'CK542', 'CK543', 'CK544', 'CK548', 'CK549', 'CK550', 'CK551', 'CK552',
        'CK554', 'CK555', 'CK556', 'CK557', 'CK558',
        'CK560', 'CK561', 'CK562', 'CK563', 'CK564', 'CK565', 'CK567',
        'CK568', 'CK569', 'CK570', 'CK573', 'CK574', 'CK575',
        'CK576', 'CK577', 'CK578', 'CK579', 'CK580', 'CK581', 'CK582', 'CK583', 'CK520', 'CK529');
