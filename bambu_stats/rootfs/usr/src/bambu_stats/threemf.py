"""Stažení 3MF z tiskárny přes implicitní FTPS (port 990) a přečtení slicer metadat.

Bambu tiskárny vyžadují TLS session reuse na datovém kanálu – standardní ftplib.FTP_TLS
to neumí, proto podtřída (vzor: ha-bambulab pybambu/bambu_client.py). Na P2S je interní
úložiště přes FTP prázdné; soubory jsou vidět jen s zapnutým „Store Sent Files on External
Storage" a připojeným USB diskem.

`Metadata/slice_info.config` (XML):
  <plate>
    <metadata key="index" value="1"/>  <metadata key="prediction" value="5935"/>  <metadata key="weight" value="20.91"/>
    <filament id="1" tray_info_idx="GFA01" type="PLA" color="#000000" used_m="5.45" used_g="17.32"/>
    <layer_filament_lists>
      <layer_filament_list filament_list="0" layer_ranges="0 83" />    (filament_list = id − 1)
    </layer_filament_lists>
"""
from __future__ import annotations

import contextlib
import ftplib
import io
import logging
import re
import socket
import ssl
import zipfile
from dataclasses import dataclass, field
from typing import NamedTuple
from xml.etree import ElementTree

LOG = logging.getLogger("threemf")
# '/cache' před '/' jako v ha-bambulab: stejné jméno bývá v obou (25. 9. 2026 „Cube 2 + …" deska 2
# v '/cache', deska 3 ve '/') a novější úlohy leží v '/cache'. Řazení podle času souboru (MDTM/MLSD)
# se přidá až po ověření výpisem FTP na P2S.
SEARCH_DIRS = ("/cache", "/", "/sdcard", "/usb", "/mnt/usb", "/media/usb", "/model", "/data")


class ImplicitFTP_TLS(ftplib.FTP_TLS):
    """FTP_TLS pro implicitní TLS (port 990) se sdílenou TLS session pro datový kanál."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._sock = None

    @property
    def sock(self):
        return self._sock

    @sock.setter
    def sock(self, value):
        if value is not None and not isinstance(value, ssl.SSLSocket):
            surovy = value
            try:
                value = self.context.wrap_socket(surovy)
            except BaseException:
                # Handshake selhal (timeout, „421 Too many connections“ v čistém textu = WRONG_VERSION_NUMBER).
                # ssl si socket po selhání zavírá sám, ale až po převzetí – tady jistota, že TCP spojení
                # nezůstane viset do úklidu paměti (tiskárna má limit spojení na IP).
                with contextlib.suppress(OSError):
                    surovy.close()
                raise
        self._sock = value

    def ntransfercmd(self, cmd, rest=None):
        conn, size = ftplib.FTP.ntransfercmd(self, cmd, rest)
        if self._prot_p:
            conn = self.context.wrap_socket(conn, server_hostname=self.host, session=self.sock.session)
        return conn, size


@dataclass
class FilamentUse:
    idx: int
    tray_info_idx: str
    type: str
    color: str | None
    used_m: float
    used_g: float


@dataclass
class PlateInfo:
    index: int
    prediction_s: int | None
    weight_g: float | None
    filaments: list[FilamentUse] = field(default_factory=list)
    # id filamentu → první vrstva, ve které se tiskne (z layer_filament_lists; prázdné u starších sliceru)
    prvni_vrstva: dict[int, int] = field(default_factory=dict)
    # surový slice_info.config, ze kterého deska je – fetch_plate ho přibalí, ať se kvůli cache nestahuje podruhé
    xml: bytes | None = field(default=None, repr=False, compare=False)


def _prvni_vrstvy(plate) -> dict[int, int]:
    """První vrstva každého filamentu desky z `layer_filament_lists`.

    `filament_list` čísluje od nuly (filament id 6 = "5", ověřeno na 3MF z P2S 16. 10. 2026),
    `layer_ranges` jsou dvojice od–do. Podle toho se pozná, v jakém pořadí tiskárna filamenty bere.
    Nečitelný záznam = žádná informace (prázdný slovník), ne částečná."""
    vrstvy: dict[int, int] = {}
    for lst in plate.iter("layer_filament_list"):
        try:
            fil = [int(x) + 1 for x in (lst.get("filament_list") or "").split()]
            rozsahy = [int(x) for x in (lst.get("layer_ranges") or "").split()]
        except ValueError:
            return {}
        if not fil or not rozsahy:
            return {}
        od = min(rozsahy)
        for f in fil:
            vrstvy[f] = min(od, vrstvy.get(f, od))
    return vrstvy


def parse_slice_info(xml_bytes: bytes) -> list[PlateInfo]:
    root = ElementTree.fromstring(xml_bytes)
    plates = []
    for plate in root.iter("plate"):
        meta = {m.get("key"): m.get("value") for m in plate.findall("metadata")}
        try:
            idx = int(meta.get("index", "1"))
        except ValueError:
            idx = 1
        pred = meta.get("prediction")
        weight = meta.get("weight")
        fils = []
        for f in plate.findall("filament"):
            try:
                fils.append(FilamentUse(idx=int(f.get("id", "0")), tray_info_idx=f.get("tray_info_idx") or "",
                                        type=f.get("type") or "", color=(f.get("color") or None),
                                        used_m=float(f.get("used_m") or 0), used_g=float(f.get("used_g") or 0)))
            except ValueError:
                continue
        plates.append(PlateInfo(index=idx, prediction_s=int(float(pred)) if pred else None,
                                weight_g=float(weight) if weight else None, filaments=fils,
                                prvni_vrstva=_prvni_vrstvy(plate)))
    return plates


def explicitni_deska(gcode_file: str) -> int | None:
    """Číslo desky, jen když ho gcode_file opravdu uvádí (…/plate_N.gcode), jinak None."""
    m = re.search(r"plate_(\d+)\.gcode", gcode_file or "")
    return int(m.group(1)) if m else None


def plate_index_from_gcode(gcode_file: str) -> int:
    deska = explicitni_deska(gcode_file)
    return deska if deska is not None else 1


# --- selhání stahování a zdraví zdroje -----------------------------------------------------------
class Chyba3MF(NamedTuple):
    """Proč se k 3MF nedošlo. kod: zaseknuty | timeout | prihlaseni | spojeni | nenalezen | soubor."""
    kod: str
    text: str


# Selhání, při kterých se FTP k souboru vůbec nedostalo. Jen ta se počítají do limitu pokusů na tisk
# (filament.MAX_CHYB_SPOJENI) – každý další pokus je další spojení na server, který jich na jednu IP
# dovolí jen pár a dělí je s ha-bambulab.
CHYBY_SPOJENI = ("zaseknuty", "timeout", "prihlaseni", "spojeni")
RESTART_TISKARNY = "FTP server tiskárny je zaseknutý, pomůže restart tiskárny"


def klasifikuj_chybu(e: BaseException) -> Chyba3MF:
    """Výjimku z FTPS zařadí a popíše tak, aby z hlášky bylo jasné, co s tím.

    Zaseknutý FTP server tiskárny (8.–9. 12. 2026, od 17. 11. bez jediného 3MF) odpovídá ještě před TLS
    nešifrovaně „421 There are too many connections from your internet address“. Klient s implicitním
    TLS to vidí jako `[SSL: WRONG_VERSION_NUMBER]`, jindy handshake vůbec nedoběhne (timeout). Obojí
    spraví jen restart tiskárny.
    """
    text = " ".join(str(e).split())[:160]
    male = text.lower()
    # Jen 421 s „too many connections“: jiné 421 (Timeout, Service not available) je běžné ukončení
    # nečinného spojení a restart tiskárny kvůli němu radit nemá smysl – spadne do obecné chyby spojení.
    if "WRONG_VERSION_NUMBER" in text or "too many connections" in male:
        return Chyba3MF("zaseknuty", f"{RESTART_TISKARNY} (421 / WRONG_VERSION_NUMBER – příliš mnoho spojení)")
    if isinstance(e, TimeoutError) or "timed out" in male:        # socket.timeout je od 3.10 TimeoutError
        if "handshake" in male:
            return Chyba3MF("zaseknuty", f"{RESTART_TISKARNY} (timeout TLS handshaku)")
        return Chyba3MF("timeout", "FTP tiskárny neodpovídá (timeout) – tiskárna vypnutá nebo mimo síť, "
                                   "jinak zaseknutý FTP server (pomůže restart tiskárny)")
    if isinstance(e, ftplib.error_perm) and text[:3] in ("530", "430", "331", "332"):
        return Chyba3MF("prihlaseni", f"přihlášení k FTP tiskárny selhalo ({text[:60]}) – změněný access code?")
    return Chyba3MF("spojeni", f"FTP tiskárny: {type(e).__name__}: {text}" if text else f"FTP tiskárny: {type(e).__name__}")


class Zdravi3MF:
    """Zdraví zdroje 3MF: poslední úspěch, poslední selhání a délka série selhání po sobě.

    Do 0.19.2 šlo selhání stažení do logu jen jako INFO a nikam jinam – od 17. 11. 2026 tak tři týdny
    nikdo nevěděl, že hlavní zdroj hmotnosti stojí. První selhání v sérii se loguje jako WARNING, další
    nejvýš jednou za VAROVAT_PO_S. Co je úspěch a co selhání, rozhoduje FilamentResolver (_zaznamenej_3mf);
    stav si ukládá do meta DB (přežije restart add-onu) a collector ho vystavuje v atributu `zdroj_hmotnosti`.
    """
    VAROVAT_PO_S = 3600

    def __init__(self):
        self.stav = "neznamy"                       # ok | chyba | neznamy (zatím žádný rozhodný pokus)
        self.posledni_ok: int | None = None
        self.posledni_chyba: str | None = None
        self.posledni_chyba_kod: str | None = None
        self.posledni_chyba_cas: int | None = None
        self.chyb_po_sobe = 0
        self._varovano = 0.0

    def uspech(self, now: float):
        if self.chyb_po_sobe:
            LOG.info("3MF z tiskárny je zase dostupný (po %d selháních)", self.chyb_po_sobe)
        self.stav, self.posledni_ok, self.chyb_po_sobe = "ok", int(now), 0

    def selhani(self, chyba: Chyba3MF, now: float, uloha: str = ""):
        self.chyb_po_sobe += 1
        self.stav = "chyba"
        self.posledni_chyba, self.posledni_chyba_kod, self.posledni_chyba_cas = chyba.text, chyba.kod, int(now)
        prvni = self.chyb_po_sobe == 1
        if prvni or now - self._varovano >= self.VAROVAT_PO_S:
            self._varovano = now
            LOG.warning("3MF%s se z tiskárny nestáhl: %s%s", f" úlohy {uloha}" if uloha else "", chyba.text,
                        "" if prvni else f" ({self.chyb_po_sobe}. selhání po sobě)")
        else:
            LOG.debug("3MF%s se z tiskárny nestáhl: %s (%d. selhání po sobě)", f" úlohy {uloha}" if uloha else "",
                      chyba.text, self.chyb_po_sobe)

    def jako_dict(self) -> dict:
        return {"stav": self.stav, "posledni_ok": self.posledni_ok, "posledni_chyba": self.posledni_chyba,
                "posledni_chyba_kod": self.posledni_chyba_kod, "posledni_chyba_cas": self.posledni_chyba_cas,
                "chyb_po_sobe": self.chyb_po_sobe}

    def nacti(self, d: dict):
        """Stav uložený před restartem add-onu (jako_dict). Nečitelný se přeskočí – zůstane 'neznamy'."""
        try:
            stav = d.get("stav")
            self.stav = stav if stav in ("ok", "chyba") else "neznamy"
            self.posledni_ok = int(d["posledni_ok"]) if d.get("posledni_ok") else None
            self.posledni_chyba = d.get("posledni_chyba") or None
            self.posledni_chyba_kod = d.get("posledni_chyba_kod") or None
            self.posledni_chyba_cas = int(d["posledni_chyba_cas"]) if d.get("posledni_chyba_cas") else None
            self.chyb_po_sobe = int(d.get("chyb_po_sobe") or 0)
        except (AttributeError, TypeError, ValueError):
            self.__init__()


class Vysledek3MF(tuple):
    """Výsledek fetch_plate: trojice (status, plate, path) jako dřív a navíc `.chyba` – Chyba3MF, když
    se k 3MF nedošlo (jinak None). Kdo trojici rozbaluje nebo porovnává, nic nepozná."""

    def __new__(cls, status: str, plate: "PlateInfo | None", path: str | None, chyba: Chyba3MF | None = None):
        self = super().__new__(cls, (status, plate, path))
        self.chyba = chyba
        return self


def _zavri(ftp):
    """QUIT a zavření socketu. ftplib.quit() socket nezavře, když QUIT selže (server neodpoví, spojení
    už spadlo) – proto close() vždy, i po výjimce."""
    try:
        ftp.quit()
    except (EOFError, OSError, *ftplib.all_errors) as e:
        LOG.debug("FTPS QUIT: %s", e)
    finally:
        with contextlib.suppress(OSError):
            ftp.close()


class PrinterFTP:
    """FTPS klient tiskárny. Jako kontext (`with PrinterFTP(…) as ftp`) vede všechny operace jedním
    spojením, bez kontextu si každá operace otevře a zavře vlastní. Tiskárna má limit spojení na jednu IP
    a dělí ho s ha-bambulab – dřív stálo jedno stažení 3MF tři spojení (hledání, stažení, cache)."""

    PORT = 990

    def __init__(self, host: str, access_code: str, timeout: int = 15):
        self.host, self._code, self.timeout = host, access_code, timeout
        self._ftp = None
        self._drzet = False

    def __enter__(self) -> "PrinterFTP":
        self._drzet = True          # spojení vznikne až s první operací
        return self

    def __exit__(self, *exc):
        self._drzet = False
        self.close()

    def close(self):
        ftp, self._ftp = self._ftp, None
        if ftp is not None:
            _zavri(ftp)

    def _connect(self) -> ImplicitFTP_TLS:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        ftp = ImplicitFTP_TLS(context=ctx, timeout=self.timeout)
        try:
            ftp.connect(self.host, self.PORT)
            ftp.login("bblp", self._code)
            ftp.prot_p()
        except BaseException:
            # uvítání 421, odmítnuté přihlášení, timeout: napůl otevřené spojení zavřít hned, ne až s úklidem paměti
            with contextlib.suppress(OSError):
                ftp.close()
            raise
        return ftp

    @contextlib.contextmanager
    def _spojeni(self):
        """Spojení pro jednu operaci; uvnitř `with PrinterFTP(…)` sdílené. Zavře se vždy – po operaci,
        nebo na konci kontextu – i když operace skončí výjimkou."""
        if self._ftp is None:
            self._ftp = self._connect()
        try:
            yield self._ftp
        finally:
            if not self._drzet:
                self.close()

    def list_dirs(self, dirs=SEARCH_DIRS) -> dict[str, list[str]]:
        out = {}
        with self._spojeni() as ftp:
            for d in dirs:
                try:
                    out[d] = ftp.nlst(d)
                except (ftplib.error_perm, ftplib.error_temp, OSError):
                    out[d] = []
        return out

    def find_3mf(self, name: str) -> list[str]:
        """Všechny 3MF, které k úloze (subtask_name) patří PŘESNĚ jménem, v pořadí, v jakém je zkoušet.

        Shoda podle začátku jména se nepoužívá: 25. 9. 2026 dostaly tisky „Cube" 3MF projektu
        „Cube 2 + Cube 2 + …" a z cívky odešlo 54,36 g místo 8,81 g. `{name}.gcode.3mf` (vyslicovaná
        úloha) má přednost před `{name}.3mf` (projekt zkopírovaný na USB může nést starý slice_info),
        holé jméno jen tehdy, když samo končí na .3mf. Pak rozhoduje pořadí adresářů (SEARCH_DIRS).
        Vrací se všichni kandidáti – stejné jméno bývá ve více adresářích a desku z nich vybere fetch_plate.
        """
        jmena = [f"{name}.gcode.3mf", f"{name}.3mf"]
        if name.lower().endswith(".3mf"):
            jmena.append(name)
        nalezene: dict[str, tuple[int, int]] = {}
        vypsano = 0
        spadlo: BaseException | None = None      # výpis ukončil pád spojení (timeout, reset, 421)
        docasna: BaseException | None = None     # první odpověď 4xx na výpis adresáře
        with self._spojeni() as ftp:
            for poradi, d in enumerate(SEARCH_DIRS):
                try:
                    entries = ftp.nlst(d)
                except ftplib.error_perm:
                    continue                # adresář na tiskárně není (550) – zkusit další
                except ftplib.error_temp as e:
                    # Server odpověděl 4xx (425/426 datový kanál, 450 adresář teď nejde): řídicí spojení je
                    # v pořádku a pokračuje se dalším adresářem. Jen 421 znamená, že server spojení ukončil.
                    if not str(e).startswith("421"):
                        docasna = docasna or e
                        continue
                    spadlo = e
                    break
                except (EOFError, OSError) as e:
                    # Spojení nebo datový kanál spadl bez odpovědi (timeout, reset): další adresáře by čekaly
                    # na tentýž timeout a na řídicím spojení může zůstat nepřečtená odpověď.
                    spadlo = e
                    break
                vypsano += 1
                for e in entries:
                    base = e.rsplit("/", 1)[-1]
                    if base in jmena:
                        cesta = e if e.startswith("/") else f"{d.rstrip('/')}/{base}"
                        nalezene.setdefault(cesta, (jmena.index(base), poradi))
        if spadlo is not None:
            # Řídicí spojení po spadlém výpisu zahodit: opožděná odpověď (425/426) by jinak přišla až
            # na RETR a hotový soubor by se hlásil jako chyba spojení. Nalezené kandidáty stáhne nové
            # spojení (otevře ho další operace). Bez kandidáta je to chyba spojení, ne „soubor nenalezen“ –
            # výpis je neúplný a soubor může ležet v adresáři, na který nedošlo (zaseknutý FTP by se jinak
            # hlásil jako chybějící USB disk).
            self.close()
            if not nalezene:
                raise spadlo
        if not vypsano and docasna is not None:
            raise docasna                   # nevypsal se ani jeden adresář – to není „soubor nenalezen“
        return sorted(nalezene, key=nalezene.__getitem__)

    def read_slice_info(self, path: str) -> bytes | None:
        """Stáhne 3MF (je to ZIP) a vrátí obsah Metadata/slice_info.config."""
        buf = io.BytesIO()
        with self._spojeni() as ftp:
            ftp.retrbinary(f"RETR {path}", buf.write)
        buf.seek(0)
        try:
            with zipfile.ZipFile(buf) as z:
                for n in z.namelist():
                    if n.endswith("slice_info.config"):
                        return z.read(n)
        except zipfile.BadZipFile:
            LOG.warning("%s není platný 3MF/ZIP", path)
        return None


def fetch_plate(host: str, access_code: str, subtask_name: str, gcode_file: str) -> Vysledek3MF:
    """Vrátí (status, plate, path) + `.chyba`. status ∈ ok|not_found|mismatch|error.

    Kandidáty z find_3mf zkouší po řadě. Když gcode_file uvádí desku (plate_N), platí první 3MF,
    který tu desku obsahuje – tiskárna umí nechat pod stejným jménem soubor s jinou deskou nebo
    starší verzi projektu. Nemá-li ji žádný, vrátí konečný stav 'mismatch' (cesta prvního kandidáta):
    dřív se vzala první deska souboru a s ní cizí hmotnost i čas (Cube: deska 3 místo 5, 54,36 g).
    Bez plate_N v názvu (kalibrace, tisk ze SD) zůstává dosavadní výběr: deska 1, jinak první deska.

    Hledání i stažení jde jedním spojením, které se zavře i po výjimce. U 'not_found' a 'error' nese
    `.chyba` zařazený důvod (klasifikuj_chybu); do logu a do zdraví zdroje ho zapisuje volající
    (FilamentResolver), tady jen DEBUG. Nalezená deska nese surový slice_info (`plate.xml`) pro cache.
    """
    try:
        with PrinterFTP(host, access_code) as ftp:
            paths = ftp.find_3mf(subtask_name)
            if not paths:
                return Vysledek3MF("not_found", None, None,
                                   Chyba3MF("nenalezen", f"3MF úlohy „{subtask_name}“ na tiskárně není (USB disk, "
                                                         f"Store Sent Files on External Storage?)"))
            want = explicitni_deska(gcode_file)
            precteno = False
            for path in paths:
                xml = ftp.read_slice_info(path)
                if not xml:
                    continue
                precteno = True
                plates = parse_slice_info(xml)
                if want is None:
                    plate = next((p for p in plates if p.index == 1), plates[0] if plates else None)
                else:
                    plate = next((p for p in plates if p.index == want), None)
                if plate:
                    plate.xml = xml
                    return Vysledek3MF("ok", plate, path)
        if want is not None and precteno:
            LOG.info("3MF k úloze %s nemá desku %d (%s) – nepoužije se", subtask_name, want, ", ".join(paths))
            return Vysledek3MF("mismatch", None, paths[0])
        return Vysledek3MF("error", None, paths[0],
                           Chyba3MF("soubor", f"3MF {paths[0]} nejde přečíst (není ZIP nebo v něm chybí slice_info.config)"))
    # ftplib.all_errors je sama n-tice – vnořená do další ji Python 3.12 odmítne až ve chvíli,
    # kdy výjimka opravdu nastane (TypeError místo tichého přeskočení). Proto rozbalit.
    except (OSError, ssl.SSLError, socket.timeout, *ftplib.all_errors) as e:
        LOG.debug("FTPS %s: %s", host, e)
        return Vysledek3MF("error", None, None, klasifikuj_chybu(e))
