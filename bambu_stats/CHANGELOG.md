# Changelog

## 0.19.4 - 2026-12-09

Vícebarevný tisk z vlastního projektu se odečte, i když barvy projektu nesedí přesně na barvy slotů.
7. a 8. 12. 2026 měly tisky M98Q2ST2 a M99D86KZ v 3MF černou `#161616` a oranžovou `#E8701A`, AMS hlásil
`#000000` a `#F98C36`. Oranžová (rozhraní podpor, 1,9 g z 60 g) zabrala pod 2 % tisku, takže nepomohlo pořadí
úseků ani vylučovací metoda – tisk měl 3MF, ale „žádnou cívku“ a ze Spoolmanu se neodečetlo nic.

- Nový krok párování `blizka_barva` (mezi pořadím úseků a vylučovací metodou): nespárovaný filament dostane
  slot, ze kterého tiskárna prokazatelně tiskla (úseky session, i krátké), se stejnou skupinou materiálu
  a nejbližší barvou. Jen jednoznačně: vzdálenost v RGB nejvýš 80, druhý nejbližší kandidát aspoň o 40 dál,
  žádné dva filamenty na jeden slot. Jinak řádky zůstávají `unmapped` jako dřív.
- Bez změny schématu DB. Číslo 0.19.4 je tímhle obsazené – nouzový rollback na kód 0.18.2 by musel dostat 0.19.5+.

## 0.19.3 - 2026-12-09

Výpadek zdroje hmotnosti se už nesmí tiše ztratit. Od 17. 11. do 9. 12. 2026 stály Pod Harfou odečty do
Spoolmanu: FTP server tiskárny byl zaseknutý (na IP HA odpovídal nešifrovaně `421 There are too many
connections`, klient to viděl jako `[SSL: WRONG_VERSION_NUMBER]` nebo timeout handshaku), cloud hmotnost
z ha-bambulab nechodila od 10. 11. a cívky jsou bez RFID. 21 tisků skončilo se zdrojem `none`, add-on to psal
jen jako INFO a `tools/check.py` končil „Vše v pořádku“. Bez změny schématu DB (stav zdroje je v lokální
tabulce `meta`, `trays_start`/`trays_end` nesou navíc `tag_uid`). Číslo 0.19.3 je tímhle obsazené – nouzový
rollback na kód 0.18.2 (větev `rollback-0.19.1`) by teď musel dostat číslo 0.19.4 nebo vyšší.
Po aktualizaci add-onu nasadit znovu automatizace (`tools/deploy_automations.py`: alarm „collector neběží“
hlídá i atribut `porucha_sberu` a nese důvod, nové hlášení „odečty filamentu stojí“).

- **Zdraví zdroje 3MF.** Každé stažení 3MF se počítá jako úspěch nebo selhání a selhání se třídí:
  zaseknutý FTP server (421 / `WRONG_VERSION_NUMBER` / timeout TLS handshaku – „FTP server tiskárny je
  zaseknutý, pomůže restart tiskárny“), tiskárna neodpovídá, přihlášení odmítnuto (access code), jiná chyba
  spojení, soubor na tiskárně není, soubor nejde přečíst. První selhání v sérii je WARNING, další nejvýš
  jednou za hodinu (dřív jen INFO „3MF fetch selhal“). „Soubor není“ u běžícího tisku je dál jen INFO
  (nahrává se až po startu) – selhání je to až na konci tisku, a ne u kalibrace ani u starého tisku
  přepočítávaného dodatečně. Stav přežije restart add-onu.
- **Atribut `zdroj_hmotnosti` u `collector_status`** (čte ho i stolní dashboard): `stav` (`ok` | `chyba` |
  `neznamy`), `posledni_ok` a `posledni_chyba_cas` (ISO se zónou nebo null), `posledni_chyba` (text),
  `chyb_po_sobe`, `bez_hmotnosti_po_sobe` – kolik posledních vlastních dokončených tisků po sobě skončilo bez
  hmotnosti (po restartu se dopočítá z DB; řadu ukončí tisk s hmotností, `settled` nebo novější tisk druhé
  lokality; systémové úlohy a pokusy do 10 min bez postupu se nepočítají). Na instanci, která tiskárnu právě
  nesbírá, je `stav` vždy `neznamy` – na FTP nesahá a uloženou chybu by jinak hlásila i po restartu tiskárny.
- **Krátký tisk bez hmotnosti se hlásí taky.** Tiché zůstávají jen pokusy do 10 min, které nic nevytiskly
  (postup 0 %). Krátký tisk s postupem je v seznamu `bez_hmotnosti`, počítá se do řady a bere ho
  i `resolve_missing` (dřív by při zaseknutém FTP propadl beze stopy).
- **Tisk bez hmotnosti je viditelný problém.** Vlastní dokončený tisk se zdrojem `none` zapíše WARNING
  „skončil bez známé hmotnosti – ze Spoolmanu se nic neodečetlo“. Dokud `bez_hmotnosti_po_sobe` ≥ 1, je
  `collector_status` ve stavu `degraded` a nový atribut `duvod` říká proč (text i pro ostatní důvody:
  plánovač, tiskárna bez zprávy, sync). `/health` se nemění – watchdog kvůli tomu add-on nerestartuje.
  V HA visí jedna trvalá notifikace (`persistent_notification`, ID `bambu_p2s_zdroj_hmotnosti`): přepíše se
  jen při změně (další tisk, jiná chyba) a zmizí, jakmile další tisk hmotnost má nebo se tisky opraví.
  Když HA službu odmítne nebo neodpovídá, je to v logu jako WARNING (poprvé a pak nejvýš jednou za hodinu,
  s HTTP kódem) a další pokus je až za 5 min, ne v každém kole plánovače.
- **Porucha sběru zvlášť: atribut `porucha_sberu`.** `degraded` kvůli tiskům bez hmotnosti může trvat dny
  a stavový spouštěč dohledu („do `degraded` na 15 min“) by po tu dobu další poruchu neohlásil. Atribut
  `porucha_sberu` nese jen důvody sběru (plánovač stojí, tiskárna déle než 5 min bez zprávy, sync déle než
  60 min bez úspěchu; jinak null), `duvod` nese všechno. Automatizace „collector tiskárny neběží“ má navíc
  šablonový spouštěč na `porucha_sberu` a samotné tisky bez hmotnosti už jako „collector neběží“ nehlásí –
  ty mají vlastní push „Odečty filamentu stojí“ (`tiskarna_odecty_stoji`, tag `tiskarna-odecty`, nejvýš
  1× za 12 h). Proti add-onu < 0.19.3 se automatizace chovají jako dřív.
- **Šetrnost k FTP tiskárny.** Po 2 selháních spojení (421, `WRONG_VERSION_NUMBER`, timeout, přihlášení)
  u jednoho tisku se už nezkouší, jen jednou na konci tisku – dřív 6 pokusů za tisk. Hledání
  i stažení 3MF jde jedním spojením (slice_info pro cache se bere z téhož stažení) a spojení se zavírá vždy:
  po výjimce při přihlášení, při selhání TLS handshaku (dřív zůstal viset surový socket do úklidu paměti)
  i po chybě uprostřed stahování. Spadlé spojení při výpisu adresáře už není „soubor nenalezen“: když výpis
  spadne až po nalezení souboru, stahuje se novým spojením (na starém může čekat opožděná odpověď), když
  před ním, je to chyba spojení. Odpověď 4xx na výpis jednoho adresáře spojení neukončí. Jako „zaseknutý,
  pomůže restart tiskárny“ se hlásí jen 421 „too many connections“ a `WRONG_VERSION_NUMBER`; jiné 421
  (ukončení nečinného spojení) je obecná chyba spojení.
- **`ams_remain` jen u cívek s RFID** (nenulové `tag_uid` nebo `tray_uuid` na začátku i na konci tisku).
  U cívky bez RFID může `remain` do tiskárny zapisovat Špulkař (`set_filament_weight`) – změna během tisku
  pak není spotřeba tisku. Session uložené starším kódem mají v `trays` jen `tray_uuid`; ten Bambu cívky
  mají nenulový, takže se pro ně nic nemění.
- **Nový příkaz `resolve_missing[:<dní>][:nanecisto]`** (výchozí 30, nejvýš 120): pro vlastní tisky bez
  hmotnosti zkusí 3MF znovu z tiskárny a doúčtuje je jako `resolve:<konec_id>`. Jen na instanci, která
  tiskárnu sbírá, a mimo tisk. **Nejdřív `:nanecisto`**: 3MF se stáhnou a spočítá se, co by se odečetlo
  z které cívky, ale nezapíše se nic (DB, cache ani Spoolman). Souhrn je po cívkách („cívka #21 60.0 g
  (2×)“), tisk po tisku je v logu. Pojistky ostrého i zkušebního běhu:
  - tisk, jehož cívka má ve Spoolmanu po konci tisku zápis, který add-on neudělal (vážení, ruční odečet
    během výpadku), se přeskočí – odečet by mohl být podruhé; rozhodne obsluha (`settled`, nebo po kontrole
    `resolve:<konec_id>`). Vlastní zápisy add-on pozná podle deníku odečtů a podle času svého posledního
    zápisu (soubor `3mf_cache/spoolman_zapisy.json`),
  - 3MF, jehož predikce nesedí na dobu tisku hlášenou tiskárnou, se nepoužije; stejně tak 3MF, který není
    s čím porovnat (session nemá dobu tisku z tiskárny, nebo soubor nemá predikci) – vlastní skupina souhrnu,
  - souhrn vyjmenuje tisky, u kterých se cívka vzala z dnešního přiřazení slotu (deník slotů pro dobu tisku
    nic nemá),
  - tisky téhož souboru sdílejí jedno stažení; tisk bez 3MF na tiskárně zůstane beze změny; první chyba
    spojení běh ukončí.
- **`resolve:<konec_id>` u tisku bez zdroje** už nevrací „přepočteno: None g (none)“, ale důvod: 3MF se
  zkoušel a jak to dopadlo, nebo se nezkoušel (vyčerpané pokusy → `resolve_missing` / `refetch_3mf`,
  instance tiskárnu nesbírá).
- **`tools/check.py`** má tři nové řádky – „Zdroj hmotnosti (3MF)“, „Tisky bez hmotnosti“ a „Odečty do
  Spoolmanu“ – a „Vše v pořádku“ píše jen bez FAIL i WARN. „Odečty do Spoolmanu“ stojí na tom, co ví add-on
  (řada tisků bez hmotnosti, fronta doúčtování starší než 15 min); `last_used` ze Spoolmanu (jen GET) je
  doplněk – cizí zápis výpadek nezakryje a tisk uzavřený ručně (`settled`, `:bez_spoolmanu`) není FAIL.
  Řádek „Collector“ není FAIL jen kvůli tiskům bez hmotnosti (hlásí je řádky o odečtech). Funguje i proti
  add-onu bez atributu `zdroj_hmotnosti` (řadu spočítá z historie).
- Postup při výpadku a přesné chování `resolve:<konec_id>` a `set_plan` je v
  `docs/troubleshooting.md` (kapitola „Odečty stojí – zdroj hmotnosti“).

## 0.19.2 - 2026-10-16

Párování filamentů 3MF na sloty AMS, když barvy projektu nesedí na barvy v AMS. Bez změny schématu DB
(nová hodnota `mapping_source` je jen text). Číslo 0.19.1 drží nouzový rollback na kód 0.18.2
(větev `rollback-0.19.1`) – kdyby byl po 0.19.2 potřeba, musí dostat vyšší číslo (0.19.3 je od 9. 12. obsazené,
tedy 0.19.4 a výš).
Nástěnku (homeassistant/dashboards/bambu_stats.py) nasadit znovu po aktualizaci add-onu.

- **Párování podle pořadí úseků.** Projekty z MakerWorldu nesou autorovy barvy (`#FFFF00`, `#0EC5FA`,
  `#FF0000`, `#FF8000`), AMS má Generic PLA s vlastními (`#FFF144`, `#46A8F9`, `#F72323`, `#F98C36`). Žádný
  filament se nespároval podle barvy, řádky zůstaly `unmapped` a ze Spoolmanu se neodečetlo nic (12. 10.
  M4RSF17W, 16. 10. M522SQ63 a M52HX4MS – vše dohledáno ručně). Teď se pořadí slotů z `tray_spans` (první
  výskyt slotu s úsekem ≥ 2 %) spáruje s pořadím filamentů podle první vrstvy v `layer_filament_lists`
  z `slice_info.config` (`mapping_source = poradi_useku`). Jen jednoznačný případ: stejný počet filamentů
  s nenulovou spotřebou a slotů, žádné dva filamenty se stejnou první vrstvou, stejná skupina materiálu
  a filamenty spárované podle barvy musí na svém místě sedět. Jinak (auto-refill, výměna cívky za tisku,
  3MF bez `layer_filament_lists`) řádky zůstanou `unmapped`. T-příkazy z G-code se nečtou – v cache je
  jen `slice_info.config`.
- **Nespárovaný filament je vidět.** `spoolman_pending` má nové atributy `nesparovane` (tisk, konec ID,
  gramy, počet filamentů, důvod), `nesparovane_pocet` a `nesparovane_g`: vlastní dokončené tisky
  posledních 120 dní s řádkem bez slotu nad 0,5 g, mimo settled a systémové úlohy. Fronta doúčtování je
  nezpracovává (není z čeho odečíst), stav senzoru se nemění. Na nástěnce se ukážou v kartě fronty
  doúčtování („Filament bez slotu AMS“), karta se zobrazí i jen kvůli nim. Zmizí po `settled` nebo po
  přepočtu, který řádky přiřadí.
- Ručně doúčtované session (`settled`, např. M4RSF17W, M522SQ63, M52HX4MS) se dál nepřepočítávají –
  oprava se na ně zpětně neuplatní. Starší nespárované session bez `settled` se samy nepřepočítají
  (fronta je nezná), jen se objeví v `nesparovane`.

## 0.19.0 - 2026-09-30

Opravy podle auditu integrace z 30. 9. 2026. Schéma DB 8 (aditivně `sessions.manual_plan_g/_m`, v logu
`DB schema 7 → 8`), kód 0.18.2 databázi se schématem 8 snese a sync si obě verze navzájem naimportují.
Nástěnku (homeassistant/dashboards/bambu_stats.py) nasadit znovu až po aktualizaci add-onu na obou lokalitách.

- **Pravidlo pro celou řadu 0.19.x: nové sloupce DB jen v `sessions`.** Lokality se nepovyšují naráz a rollback
  vrací kód 0.18.2. Ten session ze syncu bere jen se sloupci, které zná, ale filamenty, pauzy, deník slotů a HMS
  vkládá bez filtru – na neznámém sloupci by import session spadl, řádek deníku nebo HMS by se tiše zahodil.
  Hlídá to test se zmrazeným schématem 7.
- **Po opravách přes `set_plan` se na kód starší než 0.19 nevracet** (ani na připravený rollback 0.19.1, který
  nese kód 0.18.2). Starý kód ruční plán nezná: `resolve:`, `set_plan:` nebo `assign_slot:` nad opravenou
  session by ji přepočítal z 3MF v cache a odečet ze Spoolmanu zopakoval (u tří „Cube“ 119 g z #21).
- **Žádná falešná „superseded“.** Přípravná session už nepřebírá procenta a vrstvu minulého tisku a nahrazení
  jinou session nerozhoduje skok zbývajícího času (10 z 10 případů v historii byl jeden tisk rozdělený na dvě
  session, latentně 140 % odečet při přepnutí rychlosti). V přípravě je postup 0 %, takže tisk zrušený ještě
  v přípravě nic nespotřeboval (dřív ho zastaralých 100 % z minulého tisku hodnotilo jako celý). Pauza ještě
  v přípravě vyšle při RUNNING `started`. Přijaté daně (obojí se opraví přes `set_plan`): výpadek spojení od
  PREPARE do FAILED bez zachyceného RUNNING dá 0 g; zmeškaný přechod na další tisk, který jde poznat jen podle
  poklesu vrstvy, se při postupu pod 5 % sloučí do jedné session (v datech se nevyskytl).
- **Kalibrace a jiné systémové úlohy** (`print_type system` + gcode z `/usr/etc/print/`) se neevidují –
  dřív vzaly cloud hmotnost předchozího tisku (fantomových 145,5 g na obou lokalitách). Během kalibrace je
  `current_session` idle. Spotřeba nedokončeného tisku z vrstev jen po minutě tisku.
- **3MF jen podle přesného jména a tištěné desky.** Dřív stačila shoda předpony a chybějící deska spadla na
  první desku projektu (3× „Cube“ o 119 g víc z #21). Deska, kterou žádný kandidát nemá, je konečný stav
  `mismatch`. U cloud tisku se 3MF kontroluje proti čerstvé cloud hmotnosti.
- **Zastaralá cloud hmotnost se odmítá** (starší než start tisku, nebo přesně hmotnost předchozího tisku mimo
  reprint); u LAN tisku a kalibrace se živá cloud hodnota nepoužije vůbec. Živou entitu čte jen průběžný
  výpočet na instanci, která tiskárnu sbírá (s čerstvou zprávou), a konec tisku do 15 min. Uzavřená session,
  pro kterou teď není žádný zdroj spotřeby, zůstane beze změny (dřív se cívce vrátil celý odečet).
- **Příkazy z HA jen nad vlastní session.** `resolve:`, `set_plan:`, `assign_slot:`, `mark_*`, `refetch_3mf`
  a `settled:` nad tiskem druhé lokality se odmítnou; výsledek každého příkazu je v atributu `last_command`
  u `collector_status`. `refetch_3mf` jen na instanci, která tiskárnu sbírá, `assign_slot` pod zámkem.
  Dřív by tlačítko Načíst 3MF na Pod Harfou přepočítalo poslední tisk Haciendy živou cloud hmotností tisku,
  který zrovna běžel (95,8 místo 12,9 g), a z cívky #23 odečetlo 82,9 g navíc; Zmetek a V pořádku na cizím
  tisku by zůstaly jen lokálně a další sync by je přepsal.
- **Ruční plán a ruční uzavření:** `set_plan:<id>:<gramy>[:<metry>][:bez_spoolmanu]` (`-` zruší) je plán celé
  úlohy (u nedokončeného tisku se násobí postupem), má přednost před 3MF i cloudem a Spoolman se dorovná jen
  o rozdíl – dřív ho u tisku s 3MF přepsala hmotnost z 3MF, přestože příkaz hlásil úspěch. `settled:<id>`
  spotřebu hotového tisku zmrazí – určeno pro tisk ze 17. 9., který kvůli slotu bez ID cívky visí ve frontě
  doúčtování a každých 10 min vyvolával commit do sync repa.
- **Vratky do Spoolmanu přes `PUT /use`** se záporným množstvím – dřívější zápis `remaining_weight` u přečerpané
  cívky (odečteno víc než počáteční hmotnost) tento přebytek zahodil (25. 9. by tak u #21 zmizelo 175 g odečtů,
  ruční oprava o 19 s později to srovnala). Smazaná cívka (404) se bere jako vyřízená a ukáže se v `chyby`.
  Nevydařená vratka ani výpadek Spoolmanu už z deníku odečtů nic neztratí. Každý zápis do Spoolmanu je v logu
  (`Spoolman: …`).
- **Umístění a zdraví:** sonda se přeskočí, když tiskárna posílá zprávy; sběr se vypne až po 3 kolech bez
  odpovědi a s otevřenou session jen při převozu (30 min ticha a tiskárna na jiné adrese přes VPN). Dřív
  zdravé spojení shodila jediná neúspěšná 2s sonda (od 24. 9. sedm falešných „odjezdů“, jednou useknutý začátek
  tisku). Session otevřená během sondy by navíc hledání tiskárny zablokovala natrvalo a po restartu watchdogem
  uprostřed tisku by instance tiše přestala sbírat. Mrtvé spojení se obnoví samo. `/health` hlídá jen plánovač
  (restart uprostřed tisku kvůli MQTT už ne, v režimu jen synchronizace ani kvůli výpadku GitHubu), provozní
  stav ukazuje `collector_status` se stejnými atributy v obou režimech (`mode`, `open_session`,
  `printer_mqtt_connected`, `last_report_age_s`, `schema_version`, `build`, …). Stav je `degraded`, když
  sbírající instance nemá od tiskárny zprávu déle než 5 min, instanci jen se synchronizací hodinu nejde sync,
  nebo stojí plánovač – na to čeká dohled „collector tiskárny neběží“. `build` je hash zdrojového commitu ze
  souboru `BUILD`, který zapisuje až publikace a nasazení (v gitu není). Sync běží ve vlastním vlákně.
- **Sync bez churnu:** export jen při věcné změně (dřív ~150 commitů denně), stav bez počítadel aktivních HMS,
  import po záznamech (chybný záznam neshodí ostatní), git se zotaví z přerušeného rebase, token se nedostane do
  chybových hlášek. CSV záloha se obnoví i po importu z druhé lokality.
- **Deník slotů:** do Spoolmanu se propisuje jen aktuální záznam (23. 9. odečet z vyřazené #10) a předchozí
  držitel slotu se uvolní; z plánovače jen instance, která tiskárnu sbírá, a s čerstvým syncem. `set_slot`
  se stejným časem se odmítne (dřív slot v deníku zůstal bez cívky). Uzavřený tisk si při přepočtu (příkazy,
  fronta doúčtování) nechá cívku, ze které se odečítal, když deník pro dobu tisku nic nemá – dnešní přiřazení
  slotu ve Spoolmanu ho nepřestěhuje (offline brána: `resolve:` tisku z 13. 9. by přesunul 6 g z #18 na #23).
- **Kalibrace a prázdné přípravné session nejsou tisky ani ve statistikách.** Session systémové úlohy
  a přípravná session nahrazená skutečnou do 20 min bez postupu se nepočítají do tisků, historie, hodin,
  modelů, grafů, posledního tisku ani spotřeby; tlačítka bez ID míří na tisk z karty Poslední tisk. Hodiny od
  údržby jsou dál strojový čas, odečty ve Spoolmanu a sync se nemění. **Jednorázový pokles** (data
  z 29. 9.): tisků 123 → 121, historie 133 → 121, hodin 334,74 → 334,13, evidovaný filament 11,90 → 11,73 kg,
  „ostatní“ 0,146 → 0 kg; klesnou i `total_filament_kg` a `total_cost` (dlouhodobé statistiky HA zapíšou
  zápornou změnu).
- **Filament mimo evidenci po materiálech.** Po cívkách se bere nejvýš počáteční hmotnost (přečerpání není
  spotřeba) mínus odečty uzavřených tisků, sčítá se podle materiálu cívky a odečte se spotřeba tisků bez
  přiřazené cívky; cena podle průměrné ceny cívek materiálu. Hodnota **klesne zhruba z 3,3 na 2,1 kg**. Průběžné
  odečty běžícího tisku jsou do jeho konce na obou lokalitách „mimo evidenci“ (obě lokality ukazují totéž).
- **Lokalita, kde tiskárna nestojí:** sloty AMS se obnovují ze Spoolmanu každou minutu (dřív cívky z 23. 9.)
  a při nedostupném Spoolmanu zůstanou poslední hodnoty; bez otevřené session je `current_session` idle
  s atributy `mode` a `umisteni`, kontrola filamentu `unknown` s důvodem, filament a náklady běžícího tisku,
  vlhkost AMS a opotřebení trysky `unknown`. Neshoda slotu se nepočítá ze snímku tiskárny staršího než 10 min.
- **Nástěnka:** náhledy jen ty, které na lokalitě opravdu leží; u tisků ve frontě doúčtování důvod
  (např. slot s cívkou bez ID ve Spoolmanu) a nový seznam dokončených tisků bez známé hmotnosti (čekají na
  `set_plan`); hodinové grafy zarovnané na celé hodiny (tisk 23:00–23:40 byl pod 22:00); tlačítka Zmetek,
  V pořádku a Načíst 3MF jen u tisku této lokality (atribut `vlastni` u posledního tisku, HA 2026.5+).

## 0.18.2 - 2026-09-29

- **Slot, ze kterého se tiskne, se ukládá průběžně.** Průběžný zápis session (každých 10 s) nesl
  procenta a vrstvy, ale ne `tray_now_start`, `trays_start` a `tray_spans` – ty se zapsaly jen
  při začátku a konci tisku. Průběžný odečet i kontrola filamentu přitom čtou z databáze, takže
  během tisku slot neviděly: tisk začatý před založením filamentu „neměl slot" až do konce,
  kontrola hlásila unknown nebo varovala podle barvy ve sliceru a průběžný odečet šel na cizí
  cívku (odtud gramy, které se v 0.18.0 musely vracet). Po restartu add-onu uprostřed tisku se
  navíc ztrácely úseky po slotech.


## 0.18.1 - 2026-09-29

- Nespárovaný filament se přiřadí slotu vylučovací metodou: když zbyde jediný filament projektu,
  který nesedí barvou na žádný slot, a jediný slot stejného materiálu, ze kterého tiskárna
  prokazatelně tiskla a žádný jiný filament ho nezabral. Projekty ze stránek nesou autorovy barvy
  (28. 9. 2026 zelená přiřazená černé) a polovina takového tisku se dřív neodečetla nikam.


## 0.18.0 - 2026-09-27

- **Odečty do Spoolmanu se účtují po cívkách, ne po slotech.** Během tisku se spotřeba průběžně
  odečítá z cívky, kterou add-on zrovna odhaduje. Když se na konci ukázalo, že tisk šel z jiné
  cívky, dřív se odečetl celek ze správné, ale gramy průběžně stržené té první už se nevrátily.
  26. 9. 2026 takhle zůstala vyprázdněná bílá cívka, ze které se netisklo, a z #21 zmizelo 92 g.
  Nově se porovnává, co bylo z každé cívky odečteno, s tím, co z ní tisk opravdu spotřeboval,
  a rozdíl se dorovná oběma směry. Když Spoolman zrovna nejde, vratka se neztratí – zůstane jako
  nulový řádek a dorovná se po obnovení spojení.
- **U tisku z jednoho filamentu rozhoduje slot, ze kterého tiskárna tiskne, ne barva ve sliceru.**
  Projekt s bílou barvou tištěný černou se dřív přiřadil bílé cívce.
- **Barvy se porovnávají bez `#` a bez průhlednosti.** Slicer píše `#161616FF`, jindy `#161616`,
  tiskárna `161616FF`; vícebarevný tisk se kvůli tomu nespároval se sloty a neodečetl vůbec.
- Fronta nevyřízených nezahrnuje řádky bez slotu (nejdou odečíst nikdy), zato zahrnuje čekající
  vratky. Log hlásí jen skutečný posun místo „doúčtováno 5 tisků" každých pět minut.


## 0.17.5 - 2026-09-25

- Oprava 0.17.4: fantomová přípravná session se poznávala podle chybějícího času startu, jenže
  `fix_start_from_cloud` ho doplní i jí, takže oprava nezabrala a session dostaly celý plán.
  Nově se chytá samotná příčina: číslo vrstvy vyšší než počet vrstev tisku je z předchozího tisku
  a pro odhad postupu se nepoužije. Platné číslo vrstvy u zrušeného tisku se použije jako dřív.


## 0.17.4 - 2026-09-25

- **Oprava fantomové spotřeby na začátku tisku.** Přípravná session, kterou za pár vteřin nahradí
  skutečná, zdědila číslo vrstvy z předchozího, už dotištěného tisku. Postup se pak počítal jako
  „stará vrstva / nové vrstvy" – 25. 9. 2026 vyšlo 935 / 28 = 3 367 % a 1 269 g spotřeby tisku,
  který se ani nerozběhl; tři takové session srazily plnou cívku ve Spoolmanu na nulu.
  Nově: session, která nedošla do tisku, nespotřebovala nic, a postup nikdy nepřesáhne 100 %.
- Nový příkaz `resolve:<id>` – přepočítá spotřebu uzavřeného tisku; rozdíl proti už odečtenému
  se ve Spoolmanu dorovná, i vrácením.


## 0.17.3 - 2026-09-24

- **Oprava: od 0.16 se nestahoval 3MF z tiskárny.** Stahování si adresu bralo z `printer_host`,
  který je od zavedení hledání tiskárny (`printer_hosts`) prázdný → `Name does not resolve`.
  Bez 3MF add-on nezná rozdělení spotřeby mezi barvy, takže dvoubarevný tisk 24. 9. skončil
  jako jediný řádek bez slotu a neodečetl se nikam. Adresu teď dodává collector podle toho,
  kde tiskárnu našel.
- **Oprava ošetření chyby FTP (od počátku).** `ftplib.all_errors` je sama n-tice a vnořená do
  `except (…)` ji Python 3.12 odmítne — ale až ve chvíli, kdy výjimka opravdu nastane. Místo tichého
  přeskočení nestaženého 3MF to shodilo celý výpočet spotřeby.


## 0.17.2 - 2026-09-24

- **Oprava dělení spotřeby u vícebarevných tisků.** Dělení podle slotů (0.15) počítalo s tiskem
  z jednoho filamentu: každou změnu slotu bralo jako auto-refill a rozpočítalo všechny filamenty
  mezi všechny sloty. U dvoubarevného tisku by tak bílá cívka dostala podíl černé a černé cívky
  podíl bílé. Nově se každý řádek dělí jen mezi sloty, kde byl na začátku stejný materiál a barva
  — černá mezi dvě černé cívky, bílá zůstane na bílé. Slot bez známého obsahu se nepoužije vůbec.
- Když tisk celý běžel z jiného slotu se stejným filamentem, než kam ho přiřadil slicer (dvě stejné
  cívky v AMS), řádek se přesune na skutečný slot, místo aby se odečetl z cívky, která netiskla.


## 0.17.1 - 2026-09-24

- Údržbu i výměnu silikagelu jde zapsat zpětně: `maintenance_done@2026-09-18T20:00`,
  `desiccant_changed@2026-09-18T20:00`. Bez toho by interval běžel od chvíle, kdy se na zápis
  přišlo, ne od skutečné výměny — a právě proto 24. 9. 2026 chybělo datum silikagelu měněného
  18. 9. Bez času se chová jako dřív a zapíše přítomnost.


## 0.17.0 - 2026-09-24

- **Mezi lokalitami se sdílí i provozní stav, nejen tisky.** Dosud se synchronizovaly jen
  session; údržba, výměny silikagelu a deník osazení slotů zůstávaly v té databázi, kde vznikly.
  Po převozu tiskárny tak počítadlo údržby začínalo od nuly, silikagel neměl od čeho počítat
  interval (24. 9. 2026 hlásil `unknown`, i když se měnil 18. 9.) a odečty ze cívek sahaly
  na cívku, o které druhá lokalita nevěděla.
- Slučování: u časů (poslední údržba) vyhrává novější zápis, historie výměn se spojí, deník
  slotů má nově přirozený klíč (tiskárna, slot, od kdy), takže se tatáž výměna neuloží dvakrát.
  Sdílí se i HMS události.
- **Nesdílí se záměrně:** telemetrie `samples` (desítky MB, mimo svou lokalitu bezcenná) a IP
  s TLS otiskem tiskárny (v druhé síti platí jiné).
- Migrace: staré databáze můžou mít v deníku slotů duplicity z doby bez klíče — ty se při
  prvním startu sloučí, ponechá se nejnovější zápis.


## 0.16.1 - 2026-09-23

- **Oprava hledání tiskárny z 0.16.0.** Rozhodnutí „mám ji ve své síti?" se opíralo o adresu
  zvolenou pro spojení, jenže add-on běží v kontejneru s adresou 172.30.x.x — nikdy nesedla
  s podsítí tiskárny, takže i tiskárna ve vlastní LAN vyšla jako „za VPN" a instance přestala
  sbírat uprostřed tisku. Podsítě hostitele se nově berou ze Supervisoru (`/network/info`).
- Oprava schématu `printer_hosts`: položka seznamu musí být `str`, ne `str?` — Supervisor
  seznam s `str?` tiše zahodil a dorazil prázdný.


## 0.16.0 - 2026-09-23

- **Tiskárna se hledá sama, sběr se přepíná bez zásahu.** Nová volba `printer_hosts` bere seznam
  adres, na kterých tiskárna může stát. Add-on je zkouší a podle adresy, kterou si operační systém
  vybere pro spojení, pozná, jestli tiskárna stojí v jeho síti, nebo je vidět jen přes VPN. Sbírá
  vždy jen ta instance, u které tiskárna fyzicky je — přes VPN na ni dosáhnou obě a sbíraly by
  dvakrát. Kontroluje se po dvou minutách, takže po převozu se sběr rozběhne sám; nikdy se
  nepřepíná uprostřed tisku, aby se otevřená session neroztrhla.
- Do stavu collectoru přibyl údaj `umisteni` – kde tiskárna je a která lokalita ji sleduje.
- Odpadá tím ruční přepínání `printer_host` a `spoolman_url` po každém převozu.


## 0.15.1 - 2026-09-22

- **Oprava dělení spotřeby při výměně cívky.** Rozdělení podle slotů (0.15.0) bralo jako přepnutí
  i okamžik, kdy tiskárna během pauzy na výměnu filamentu ohlásila cizí slot — 22. 9. 2026 takhle
  přiskočily 4 g šedého PETG k tisku, který celý běžel z černého PLA. Nově se úsek založí jen
  za běhu tisku, ignoruje se slot hlášený jako prázdný a úsek kratší než 2 % postupu; po odpadnutí
  takového zákmitu se sousední úseky téhož slotu zase spojí v jeden.
- Ruční výměna cívky ve stejném slotu se tím pádem nezaznamená vůbec — tu pozná jen obsluha
  a opraví se ručně. Auto-refill, kvůli kterému dělení vzniklo, mění slot za běhu a zachytí se.


## 0.15.0 - 2026-09-21

- **Auto-refill AMS se konečně zaznamená.** Když ve slotu dojde filament, AMS sáhne po jiné cívce
  stejné barvy a tiskne dál. Dosud se celá spotřeba připsala slotu, ve kterém tisk začal, a cívka,
  ze které se dotisklo, zůstala v evidenci nedotčená (21. 9. 2026 takhle ušlo 142 g a dojetá cívka
  vypadala, že má ještě 237 g). Nově session vede úseky tisku po slotech (`tray_spans`) a spotřeba
  se mezi cívky rozdělí poměrem podle procenta postupu. Dělené řádky nesou `is_estimate=1`
  a `mapping_source='refill_split'` — poměr podle procent je odhad, spotřeba na procento není
  rovnoměrná, ale je to řádově blíž pravdě než všechno na jednu cívku.
- Schéma databáze 7 (přibyl sloupec `sessions.tray_spans`, migrace je aditivní).


## 0.14.2 - 2026-09-20

- **Oprava:** doúčtování do Spoolmanu se nově týká jen vlastních tisků. Tisky naimportované gitem
  z druhé lokality (`origin` jiné instance) se přeskakují – jinak by je odečetly obě instance a
  filament by ze cívky zmizel dvakrát. Platí pravidlo: do Spoolmanu zapisuje ta instance, u které
  tiskárna fyzicky stojí.


## 0.14.1 - 2026-09-20

- **Oprava:** doúčtování fronty do Spoolmanu se zacyklilo. `flush_pending_spools()` se po úspěšném
  kole volal znovu, ale za „úspěch" považoval i tisk, u kterého se odečet schválně odložil (cívka
  ve slotu není ve Spoolmanu). Fronta tím nikdy neubyla, rekurze běžela dál a tytéž tisky se
  odečítaly pořád dokola – 20. 9. 2026 to vyprázdnilo cívky 13 a 17. Nově se rekurze spustí jen
  tehdy, když fronta opravdu ubyla, a nejvýš 5×.

## 0.14.0 - 2026-09-17
- set_slot umi i cas vymeny: set_slot:<slot>:<spool|->:<popis>@<ISO cas>. Dulezite, kdyz se zapisuje zpetne –
  tisky se pak priradi civce, ktera byla ve slotu v dobe tisku.

## 0.13.2 - 2026-09-16
- Slot ukazuje i civku zapsanou jen lokalne (bez ID ve Spoolmanu), s poznamkou 'mimo Spoolman'.

## 0.13.1 - 2026-09-16
- Kdyz je ve slotu civka zapsana jen lokalne (Spoolman ji jeste nezna), odecet se odlozi misto strzeni z predchozi civky.

## 0.13.0 - 2026-09-14
- Lokalni denik osazeni slotu: prikaz set_slot:<slot>:<spool_id>[:<popis>] zapise, co je ve slotu, i kdyz je Spoolman
  nedostupny. Pri doucovani se pouzije civka, ktera byla ve slotu v dobe tisku; po obnoveni spojeni se prirazeni
  propise do Spoolmanu.

## 0.12.0 - 2026-09-12
- Kdyz je Spoolman nedostupny (jina lokalita, vypadek VPN), spotreba se drzi lokalne a po obnoveni spojeni se
  automaticky doucuje (kazdych 5 min). Novy senzor spoolman_pending ukazuje, kolik tisku a gramu ceka.

## 0.11.0 - 2026-09-12
- Rezim 'jen synchronizace': bez printer_host/access_code instance nesleduje tiskarnu, jen stahuje sdilenou historii
  z git repa a publikuje statistiky. Pro lokalitu, kde tiskarna prave nestoji.

## 0.10.1 - 2026-09-12
- Neznamy obsah slotu ('?', Empty) uz nehlasi neshodu civky (tiskarna slot necte behem tisku / refill bez RFID).

## 0.10.0 - 2026-09-12
- Zmetky: tlacitka 'Posledni tisk byl zmetek' / 'byl v poradku' (prikazy mark_defect[:<id>[:<poznamka>]], mark_ok),
  senzor defect_prints, zmetek se nepocita do uspesnosti ani do uspesnych tisku (filament zustava spotrebovany).

## 0.9.2 - 2026-09-12
- Kontrola filamentu porovnava zbyvajici potrebu tisku (plan minus uz odectene) se zbytkem civky. Drive se cely plan
  porovnaval s civkou uz snizenou prubeznym odectem, takze deficit vychazel prehnany.

## 0.9.1 - 2026-09-12
- Atributy u celkoveho filamentu se konecne publikuji (klic byl total_filament_attrs misto total_filament_kg_attrs):
  podil odhadu, zdroje, evidovane vs. neevidovane kg.

## 0.9.0 - 2026-09-12
- Celkova spotreba a utrata za filament zahrnuji i to, co ubylo z civek mimo evidovane tisky (starsi tisky pred
  zavedenim add-onu). Pocita se ze Spoolmanu: ubytek civky minus odecty nasich session. Nove entity
  filament_untracked_kg a cost_untracked, rozpad v atributech total_filament_kg / total_cost.

## 0.8.1 - 2026-09-10
- OPRAVA: resolve filamentu bezel soubezne z planovace i z retry marku a odecet ze civky se provedl dvakrat.
  Nove je resolve serializovany zamkem.

## 0.8.0 - 2026-09-10
- Prubezny odecet ze civky ve Spoolmanu behem tisku (kazdych 5 min, jen prirustky nad 5 g, strop 90 % odhadu),
  po dokonceni dopocet na plnou spotrebu. Pri revizi planu dolu se prebytek vrati (PATCH remaining_weight).
- Statistiky (kg, pocty, naklady) zustavaji jen za dokoncene tisky.

## 0.7.2 - 2026-09-10
- Kdyz ma stejny slot prirazeno vic civek (Spoolman neumi extra smazat), bere se naposledy pouzita.

## 0.7.1 - 2026-09-10
- Sloty se kontroluji kazdou minutu (zmena prirazeni civky ve Spoolmanu se projevi hned) a po prikazu recompute.

## 0.7.0 - 2026-09-10
- Detekce neshody civky: kdyz tiskarna hlasi u slotu jiny material nez civka prirazena ve Spoolmanu, slot dostane ⚠
  a entita slot_mismatch prepne na on (automatizace posle push). Brani odectu z chybne civky.

## 0.6.1 - 2026-09-10
- Historie vymen silikagelu se doplni i z drive zaznamenaneho casu (pred 0.6.0).

## 0.6.0 - 2026-09-10
- Vlhkost AMS v case: entita ams_humidity_history (48 h po hodinach, 90 dni po dnech min/prum/max z telemetrie),
  historie vymen silikagelu a udrzby v meta (desiccant_changed_history / maintenance_done_history) a jako body v grafu.

## 0.5.2 - 2026-09-10
- 3MF z cache drzi threemf_status=ok (zdroj hmotnosti se po refetch nezobrazoval).

## 0.5.1 - 2026-09-09
- Nahled modelu se uklada i pri dokonceni, refetch a periodicky u bezici session.

## 0.5.0 - 2026-09-09
- Kontrola filamentu pred tiskem (filament_check: plan per slot vs. zbyvajici gramy civky ve Spoolmanu).
- Udrzba: tlacitka maintenance_done / desiccant_changed, senzory hours_since_maintenance, prints_since_maintenance,
  days_since_desiccant, nozzle_wear; options maintenance_every_hours, desiccant_every_days.
- Nahledy modelu do /config/www/bambu_stats/covers (map homeassistant_config), sloupec img v historii; statistiky per model (models).

## 0.4.2 - 2026-09-09
- Entity slot_1..4: co je v AMS slotech podle Spoolmanu (nazev civky, barva, zbyva g, cena), fallback udaje tiskarny.

## 0.4.1 - 2026-09-09
- Oprava: u uzavrene session se uz necte ziva cloud hmotnost (patri dalsimu tisku). Prikaz set_plan:<konec_id>:<g>[:<m>].

## 0.4.0 - 2026-09-09
- Spoolman: odecet spotreby z civky prirazene ke slotu (SpoolmanSync extra.active_tray / RFID extra.tag), cena tisku
  ze skutecne ceny civky; option spoolman_url. Sloupce spool_id, spool_price_per_kg, spool_deducted_g.
- Slot filamentu se zachyti pri prechodu do RUNNING (v PREPARE byva 255 -> material 'ostatni'). Prikaz
  assign_slot:<konec_id>:<tray_global> pro rucni doplneni.

## 0.3.1 – 2026-09-09
- Výchozí options obsahují `printers: []` (Supervisor jinak hlásí chybějící klíč).

## 0.3.0 – 2026-09-09
- Synchronizace historie mezi lokalitami přes sdílený privátní git repozitář (`sync_repo`, `sync_token`, `sync_instance`).
  Sloupce `origin`/`synced_ts` v sessions, `git` v image.

## 0.2.1 – 2026-09-09
- Nákladové entity mají jednotku jako symbol měny (Kč) místo ISO kódu.

## 0.2.0 – 2026-09-09
- Náklady na filament: options `filament_prices` (cena/kg podle materiálu) a `currency`; entity `total_cost`,
  `cost_{today,7d,30d}`, `avg_cost_per_print`, `current_cost`; sloupec `cost` v řadách `usage`, `c` v historii.

## 0.1.3 – 2026-09-09
- Nová entita `current_filament_g` – odhad zatím spotřebovaného filamentu běžícího tisku (plán × %).
- Řady pro grafy s volitelným rozsahem: hourly (48 h z telemetrie), daily (365), weekly (104), monthly (vše).
- Začátek session obnovené odhadem se upřesní z ha-bambulab `*_start_time` (Bambu cloud).

## 0.1.2 – 2026-09-08
- Nastavení: plochá pole pro jednu tiskárnu (printer_host, printer_serial, access_code…). Seznam `printers` v UI
  add-onu ztrácel hodnoty; zůstává jen jako pokročilá volba pro více tiskáren.

## 0.1.1 – 2026-09-08
- MQTT Discovery: `default_entity_id` místo odstraněného `object_id` (HA 2026.x) – bez toho HA entity nevytvořil.
- CSV export historie do /share/bambu_stats/.

## 0.1.0 – 2026-09-08
- První verze: sběr MQTT z tiskárny, detekce tiskových session, SQLite historie,
  spotřeba filamentu (3MF/USB → ha-bambulab cloud → AMS remain), MQTT Discovery statistik.
