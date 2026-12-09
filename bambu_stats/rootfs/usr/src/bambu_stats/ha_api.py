"""Čtení entit Home Assistantu přes Supervisor proxy (homeassistant_api: true).

Jediný zápis je volání služby (call_service) – add-on jím zakládá a ruší svou trvalou notifikaci."""
from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request

LOG = logging.getLogger("ha_api")


class HomeAssistant:
    def __init__(self, token: str | None = None, base: str | None = None):
        self.token = token or os.environ.get("SUPERVISOR_TOKEN", "")
        self.base = base or os.environ.get("HA_API_BASE", "http://supervisor/core/api")
        self.last_error: str | None = None      # proč selhalo poslední call_service (None = prošlo)

    @property
    def available(self) -> bool:
        return bool(self.token)

    def _get(self, path: str, timeout=10):
        req = urllib.request.Request(f"{self.base}{path}", headers={"Authorization": f"Bearer {self.token}"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())

    def _post(self, path: str, payload: dict, timeout=10):
        req = urllib.request.Request(f"{self.base}{path}", data=json.dumps(payload).encode(), method="POST",
                                     headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read()

    def call_service(self, domain: str, service: str, data: dict) -> bool:
        """Zavolá službu HA (POST /services/<domain>/<service>). False = nepovedlo se (HA startuje,
        bez tokenu, služba odmítnuta) – důvod je v last_error, o opakování a hlášení rozhoduje volající,
        výjimka ven nejde."""
        if not self.available:
            self.last_error = "bez tokenu Supervisoru"
            return False
        try:
            self._post(f"/services/{domain}/{service}", data)
            self.last_error = None
            return True
        except urllib.error.HTTPError as e:
            self.last_error = f"HTTP {e.code}"
            LOG.debug("HA služba %s.%s → %s", domain, service, e.code)
        except (urllib.error.URLError, OSError, ValueError) as e:
            self.last_error = f"HA nedostupný: {str(e)[:80]}"
            LOG.debug("HA nedostupný: %s", e)
        return False

    def state(self, entity_id: str) -> dict | None:
        if not self.available or not entity_id:
            return None
        try:
            return self._get(f"/states/{entity_id}")
        except urllib.error.HTTPError as e:
            LOG.debug("HA %s → %s", entity_id, e.code)
        except (urllib.error.URLError, OSError, ValueError) as e:
            LOG.debug("HA nedostupný: %s", e)
        return None

    def numeric(self, entity_id: str) -> float | None:
        st = self.state(entity_id)
        if not st:
            return None
        try:
            v = float(st.get("state"))
            return v if v > 0 else None
        except (TypeError, ValueError):
            return None

    def image(self, entity_id: str) -> bytes | None:
        """Stáhne obrázek image entity (např. náhled modelu z ha-bambulab) přes image_proxy."""
        if not self.available or not entity_id:
            return None
        try:
            req = urllib.request.Request(f"{self.base}/image_proxy/{entity_id}", headers={"Authorization": f"Bearer {self.token}"})
            with urllib.request.urlopen(req, timeout=20) as r:
                data = r.read()
                return data if len(data) > 500 else None
        except (urllib.error.URLError, OSError) as e:
            LOG.debug("image %s: %s", entity_id, e)
            return None

    def config(self) -> dict | None:
        try:
            return self._get("/config") if self.available else None
        except Exception:
            return None
