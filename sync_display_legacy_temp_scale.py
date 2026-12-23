#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Display-Skala vom Asset auf dnt-LW-eTRV-C übertragen
====================================================
Verarbeitet nur Customer mit dem Server-Attribut useDeviceDisplay = true.
Sucht dort Assets mit displayLegacyTempScale und gleicht die Anzeige der
verbundenen Thermostate dnt-LW-eTRV-C daran an.

Ablauf je Device:
  1. Client-Attribut displayOptions fehlt oder ist unlesbar
       → Hex BB (GET_DISPLAY_CONFIG)
  2. displayOptions.en_legacy_temp_scale entspricht dem Asset-Wert
       → nichts senden
  3. Wert weicht ab
       → Hex 3C + Konfigurationsbyte (SET_DISPLAY_CONFIG)
         Bit 3 = en_legacy_temp_scale, übrige Bits aus displayOptions

Verwendung:
  python3 sync_display_legacy_temp_scale.py --dry-run
  python3 sync_display_legacy_temp_scale.py <customer-id> --dry-run
  python3 sync_display_legacy_temp_scale.py <customer-id>
  python3 sync_display_legacy_temp_scale.py --max 5 --dry-run

.env: THINGBOARD_USERNAME, THINGBOARD_PASSWORD, LNS_API_URL, LNS_API_KEY
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import requests

from heatmanager_common.config import (
    LNS_API_KEY,
    LNS_API_URL,
    REQUEST_TIMEOUT,
    THINGSBOARD_BASE_URL,
    THINGSBOARD_PASSWORD,
    THINGSBOARD_USERNAME,
)

ASSET_ATTR = "displayLegacyTempScale"
DEVICE_ATTR = "displayOptions"
CUSTOMER_ATTR = "useDeviceDisplay"
QUERY_PAYLOAD = "BB"  # COMMAND_ID_GET_DISPLAY_CONFIG (59)
SET_COMMAND = "3C"  # COMMAND_ID_SET_DISPLAY_CONFIG (60)
ETRV_C_TYPES = {"dnt-lw-etrv-c", "lw-etrv-c"}
PAGE_SIZE = 1000
VALID_ORIENTATIONS = {0, 90, 180, 270}

TOKEN: str = ""
SESSION = requests.Session()

_asset_cache: Dict[str, Dict[str, Any]] = {}
_path_cache: Dict[str, str] = {}
_device_cache: Dict[str, Dict[str, Any]] = {}


def _auth_headers() -> Dict[str, str]:
    return {
        "X-Authorization": f"Bearer {TOKEN}",
        "Content-Type": "application/json",
    }


def login_to_thingsboard() -> bool:
    global TOKEN
    if not THINGSBOARD_USERNAME or not THINGSBOARD_PASSWORD:
        print("❌ THINGBOARD_USERNAME / THINGBOARD_PASSWORD fehlen in .env")
        return False
    url = f"{THINGSBOARD_BASE_URL}/api/auth/login"
    try:
        response = SESSION.post(
            url,
            json={"username": THINGSBOARD_USERNAME, "password": THINGSBOARD_PASSWORD},
            headers={"Content-Type": "application/json"},
            timeout=REQUEST_TIMEOUT,
        )
        if response.status_code == 200:
            TOKEN = response.json().get("token", "")
            SESSION.headers.update(_auth_headers())
            print("✅ Login erfolgreich")
            return True
        print(f"❌ Login fehlgeschlagen: {response.status_code} - {response.text}")
        return False
    except requests.exceptions.RequestException as e:
        print(f"❌ Fehler beim Login: {e}")
        return False


def _entity_id(entity: Dict[str, Any]) -> Optional[str]:
    eid = entity.get("id")
    if isinstance(eid, dict):
        return eid.get("id")
    if isinstance(eid, str):
        return eid
    return None


def get_customer_info(customer_id: str) -> Optional[Dict[str, Any]]:
    url = f"{THINGSBOARD_BASE_URL}/api/customer/{customer_id}"
    response = SESSION.get(url, headers=_auth_headers(), timeout=REQUEST_TIMEOUT)
    if response.status_code == 200:
        return response.json()
    return None


def _get_all_pages(url: str, page_size: int = PAGE_SIZE) -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    page = 0
    while True:
        response = SESSION.get(
            url,
            headers=_auth_headers(),
            params={"pageSize": page_size, "page": page},
            timeout=60,
        )
        if response.status_code != 200:
            raise RuntimeError(
                f"Laden fehlgeschlagen ({url}): HTTP {response.status_code} - {response.text}"
            )
        data = response.json()
        items.extend(data.get("data", []))
        if not data.get("hasNext", False):
            break
        page += 1
    return items


def parse_jsonish(value: Any) -> Any:
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text
    return value


def parse_bool(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        text = value.strip().lower()
        if text in {"true", "1", "yes", "ja"}:
            return True
        if text in {"false", "0", "no", "nein"}:
            return False
    return None


def nested_value(data: Dict[str, Any], key: str) -> Any:
    item = data.get(key)
    if isinstance(item, dict) and "value" in item:
        return item.get("value")
    return item


def parse_display_options(raw: Any) -> Optional[Dict[str, Any]]:
    data = parse_jsonish(raw)
    if not isinstance(data, dict):
        return None
    legacy = parse_bool(nested_value(data, "en_legacy_temp_scale"))
    color = parse_bool(nested_value(data, "color_inversion"))
    orientation_raw = nested_value(data, "orientation")
    try:
        orientation = int(orientation_raw)
    except (TypeError, ValueError):
        orientation = None
    if legacy is None:
        return None
    return {
        "en_legacy_temp_scale": legacy,
        "color_inversion": False if color is None else color,
        "orientation": 0 if orientation not in VALID_ORIENTATIONS else orientation,
        "raw": data,
    }


def encode_display_config(
    orientation: int, color_inversion: bool, legacy_scale: bool
) -> str:
    """SET_DISPLAY_CONFIG: 3C + Byte (Bits 0-1 Orientierung, Bit 2 Farbe, Bit 3 Skala)."""
    ori = orientation if orientation in VALID_ORIENTATIONS else 0
    byte = (ori // 90) & 0x03
    if color_inversion:
        byte |= 0x04
    if legacy_scale:
        byte |= 0x08
    return f"{SET_COMMAND}{byte:02X}"


def latest_attr(row: Dict[str, Any], key: str) -> Any:
    return ((row.get("latest") or {}).get("ATTRIBUTE") or {}).get(key, {}).get("value")


def field_value(row: Dict[str, Any], key: str) -> str:
    value = ((row.get("latest") or {}).get("ENTITY_FIELD") or {}).get(key, {}).get("value")
    return "" if value is None else str(value)


def query_body(entity_filter: Dict[str, Any], page: int) -> Dict[str, Any]:
    return {
        "entityFilter": entity_filter,
        "pageLink": {"pageSize": PAGE_SIZE, "page": page},
        "entityFields": [
            {"type": "ENTITY_FIELD", "key": "name"},
            {"type": "ENTITY_FIELD", "key": "label"},
            {"type": "ENTITY_FIELD", "key": "type"},
        ],
        "latestValues": [{"type": "ATTRIBUTE", "key": ASSET_ATTR}],
    }


def customer_asset_ids(customer_id: str) -> List[str]:
    assets = _get_all_pages(f"{THINGSBOARD_BASE_URL}/api/customer/{customer_id}/assets")
    ids: List[str] = []
    for asset in assets:
        aid = _entity_id(asset)
        if aid:
            ids.append(aid)
            _asset_cache[aid] = asset
    return ids


def get_all_customers() -> List[Dict[str, Any]]:
    return _get_all_pages(f"{THINGSBOARD_BASE_URL}/api/customers")


def get_customer_attributes(customer_id: str) -> Dict[str, Any]:
    url = (
        f"{THINGSBOARD_BASE_URL}/api/plugins/telemetry/CUSTOMER/{customer_id}"
        f"/values/attributes"
    )
    try:
        response = SESSION.get(url, headers=_auth_headers(), timeout=REQUEST_TIMEOUT)
        if response.status_code != 200:
            return {}
        data = response.json()
        attributes: Dict[str, Any] = {}
        if isinstance(data, list):
            for attr in data:
                if isinstance(attr, dict) and "key" in attr:
                    attributes[attr["key"]] = attr.get("value")
        elif isinstance(data, dict):
            attributes = data
        return attributes
    except requests.exceptions.RequestException:
        return {}


def customer_uses_device_display(customer_id: str) -> bool:
    attrs = get_customer_attributes(customer_id)
    return parse_bool(attrs.get(CUSTOMER_ATTR)) is True


def customers_with_device_display(
    customer_id: Optional[str] = None,
) -> List[Dict[str, str]]:
    selected: List[Dict[str, str]] = []
    if customer_id:
        info = get_customer_info(customer_id) or {}
        title = (info.get("title") or customer_id).strip()
        if customer_uses_device_display(customer_id):
            selected.append({"id": customer_id, "title": title})
        else:
            print(
                f"⏭️  {title}: {CUSTOMER_ATTR} ist nicht gesetzt, Customer wird übersprungen"
            )
        return selected

    print("📋 Lade Customer …")
    customers = get_all_customers()
    print(f"   {len(customers)} Customer gefunden")
    for customer in customers:
        cid = _entity_id(customer)
        if not cid:
            continue
        title = (customer.get("title") or cid).strip()
        if customer_uses_device_display(cid):
            selected.append({"id": cid, "title": title})
            print(f"   ✅ {title}: {CUSTOMER_ATTR}=true")
    print(f"✅ {len(selected)} Customer mit {CUSTOMER_ATTR}")
    return selected


def fetch_asset_rows_for_customer(customer_id: str, customer_title: str) -> List[Dict[str, Any]]:
    ids = customer_asset_ids(customer_id)
    print(f"📋 {customer_title}: {len(ids)} Assets")
    rows: List[Dict[str, Any]] = []
    if not ids:
        return rows
    for start in range(0, len(ids), PAGE_SIZE):
        chunk = ids[start : start + PAGE_SIZE]
        response = SESSION.post(
            f"{THINGSBOARD_BASE_URL}/api/entitiesQuery/find",
            headers=_auth_headers(),
            json=query_body(
                {"type": "entityList", "entityType": "ASSET", "entityList": chunk},
                0,
            ),
            timeout=60,
        )
        if response.status_code != 200:
            raise RuntimeError(
                f"Asset-Abfrage fehlgeschlagen: HTTP {response.status_code} - {response.text}"
            )
        rows.extend((response.json() or {}).get("data") or [])
        print(f"   Attribute {min(start + PAGE_SIZE, len(ids))}/{len(ids)}")
    return rows


def fetch_asset_rows(customers: List[Dict[str, str]]) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for customer in customers:
        rows.extend(fetch_asset_rows_for_customer(customer["id"], customer["title"]))
    return rows


def get_device(device_id: str) -> Optional[Dict[str, Any]]:
    if device_id in _device_cache:
        return _device_cache[device_id]
    url = f"{THINGSBOARD_BASE_URL}/api/device/{device_id}"
    try:
        response = SESSION.get(url, headers=_auth_headers(), timeout=REQUEST_TIMEOUT)
        if response.status_code == 200:
            device = response.json()
            _device_cache[device_id] = device
            return device
    except requests.exceptions.RequestException:
        pass
    return None


def get_asset(asset_id: str) -> Optional[Dict[str, Any]]:
    if asset_id in _asset_cache:
        return _asset_cache[asset_id]
    url = f"{THINGSBOARD_BASE_URL}/api/asset/{asset_id}"
    try:
        response = SESSION.get(url, headers=_auth_headers(), timeout=REQUEST_TIMEOUT)
        if response.status_code == 200:
            asset = response.json()
            _asset_cache[asset_id] = asset
            return asset
    except requests.exceptions.RequestException:
        pass
    return None


def asset_display(asset: Dict[str, Any]) -> str:
    label = (asset.get("label") or "").strip()
    name = (asset.get("name") or "").strip()
    if label and name and label != name:
        return f"{label} ({name})"
    return label or name or "?"


def device_label(device: Dict[str, Any]) -> str:
    label = device.get("label") or ""
    if not label:
        additional = device.get("additionalInfo") or {}
        label = additional.get("label") or ""
    return str(label).strip()


def device_display(device: Dict[str, Any]) -> str:
    label = device_label(device)
    name = (device.get("name") or "").strip()
    if label and name and label != name:
        return f"{label} [{name}]"
    return label or name or "?"


def type_key(device_type: str) -> str:
    return (device_type or "").strip().lower()


def get_asset_hierarchy_path(asset_id: str, visited: Optional[Set[str]] = None) -> str:
    if asset_id in _path_cache:
        return _path_cache[asset_id]

    if visited is None:
        visited = set()
    if asset_id in visited:
        return "…"
    visited.add(asset_id)

    asset = get_asset(asset_id)
    if not asset:
        path = f"(Asset {asset_id[:8]}…)"
        _path_cache[asset_id] = path
        return path

    display = asset_display(asset)
    url = f"{THINGSBOARD_BASE_URL}/api/relations"
    params = {
        "toId": asset_id,
        "toType": "ASSET",
        "fromType": "ASSET",
        "relationType": "Contains",
    }
    try:
        response = SESSION.get(
            url, headers=_auth_headers(), params=params, timeout=REQUEST_TIMEOUT
        )
        if response.status_code == 200:
            relations = response.json()
            if isinstance(relations, list):
                for rel in relations:
                    frm = rel.get("from") or {}
                    if frm.get("entityType") == "ASSET" and frm.get("id"):
                        parent_path = get_asset_hierarchy_path(frm["id"], visited)
                        path = f"{parent_path} > {display}"
                        _path_cache[asset_id] = path
                        return path
    except requests.exceptions.RequestException:
        pass

    _path_cache[asset_id] = display
    return display


def get_asset_device_ids(asset_id: str) -> List[str]:
    url = f"{THINGSBOARD_BASE_URL}/api/relations"
    params = {
        "fromId": asset_id,
        "fromType": "ASSET",
        "toType": "DEVICE",
        "relationType": "Contains",
    }
    ids: List[str] = []
    try:
        response = SESSION.get(
            url, headers=_auth_headers(), params=params, timeout=REQUEST_TIMEOUT
        )
        if response.status_code != 200:
            return ids
        relations = response.json()
        if not isinstance(relations, list):
            return ids
        seen: Set[str] = set()
        for rel in relations:
            to_entity = rel.get("to") or {}
            if to_entity.get("entityType") != "DEVICE":
                continue
            did = to_entity.get("id")
            if did and did not in seen:
                seen.add(did)
                ids.append(did)
    except requests.exceptions.RequestException:
        pass
    return ids


def get_client_attribute(device_id: str, key: str) -> Tuple[bool, Any]:
    """Returns (vorhanden, Wert). vorhanden=False wenn das Attribut fehlt."""
    url = (
        f"{THINGSBOARD_BASE_URL}/api/plugins/telemetry/DEVICE/{device_id}"
        f"/values/attributes/CLIENT_SCOPE"
    )
    try:
        response = SESSION.get(
            url,
            headers=_auth_headers(),
            params={"keys": key},
            timeout=REQUEST_TIMEOUT,
        )
        if response.status_code != 200:
            return False, None
        data = response.json()
        if isinstance(data, list):
            for attr in data:
                if isinstance(attr, dict) and attr.get("key") == key:
                    return True, attr.get("value")
            return False, None
        if isinstance(data, dict) and key in data:
            return True, data.get(key)
    except requests.exceptions.RequestException:
        pass
    return False, None


def send_lns_downlink(device_id: str, frm_payload: str, dry_run: bool = False) -> bool:
    body = {
        "deviceId": device_id,
        "frm_payload": frm_payload,
        "confirmed": False,
        "priority": "NORMAL",
    }
    if dry_run:
        print(f"      📤 DRY-RUN → {frm_payload}")
        return True

    headers = {
        "Content-Type": "application/json",
        "X-API-Key": LNS_API_KEY or "",
    }
    try:
        response = SESSION.post(
            LNS_API_URL, json=body, headers=headers, timeout=REQUEST_TIMEOUT
        )
        if response.status_code in (200, 201, 202):
            print(f"      ✅ gesendet → {frm_payload}")
            return True
        print(
            f"      ❌ HTTP {response.status_code} - {response.text}",
            file=sys.stderr,
        )
        return False
    except requests.exceptions.RequestException as e:
        print(f"      ❌ {e}", file=sys.stderr)
        return False


def collect_matching_assets(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    matched: List[Dict[str, Any]] = []
    for row in rows:
        raw = latest_attr(row, ASSET_ATTR)
        if raw is None or raw == "":
            continue
        parsed = parse_bool(raw)
        entity_id = ((row.get("entityId") or {}).get("id")) or ""
        if not entity_id:
            continue
        matched.append(
            {
                "id": entity_id,
                "name": field_value(row, "name"),
                "label": field_value(row, "label"),
                "type": field_value(row, "type"),
                "raw": raw,
                "value": parsed,
            }
        )
    return matched


def etrv_c_on_asset(asset_id: str) -> List[Dict[str, Any]]:
    devices: List[Dict[str, Any]] = []
    for did in get_asset_device_ids(asset_id):
        device = get_device(did)
        if device and type_key(device.get("type") or "") in ETRV_C_TYPES:
            devices.append(device)
    return devices


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Nur Customer mit useDeviceDisplay: Assets mit displayLegacyTempScale, "
            "Display-Skala der verbundenen dnt-LW-eTRV-C an den Asset-Wert anpassen."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Beispiele:
  python3 sync_display_legacy_temp_scale.py --dry-run
  python3 sync_display_legacy_temp_scale.py dafe3a60-... --dry-run
  python3 sync_display_legacy_temp_scale.py dafe3a60-... --max 5 --dry-run
  python3 sync_display_legacy_temp_scale.py dafe3a60-...
""",
    )
    parser.add_argument(
        "customer_id",
        nargs="?",
        help=(
            "ThingsBoard Customer-ID (UUID). Ohne Angabe: alle Customer "
            f"mit {CUSTOMER_ATTR}=true"
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Downlinks nur anzeigen, nicht senden",
    )
    parser.add_argument(
        "--max",
        type=int,
        metavar="N",
        help="Nur die ersten N Assets mit dem Attribut verarbeiten (Testlauf)",
    )
    parser.add_argument(
        "--export",
        metavar="CSV",
        help="CSV-Pfad (Standard: output/display_legacy_temp_scale_<scope>_<zeit>.csv)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    customer_id = (args.customer_id or "").strip() or None

    if args.max is not None and args.max < 1:
        print("❌ --max muss >= 1 sein", file=sys.stderr)
        sys.exit(1)

    if not login_to_thingsboard():
        sys.exit(1)

    if customer_id:
        customer = get_customer_info(customer_id)
        if not customer:
            print(f"❌ Customer nicht gefunden: {customer_id}", file=sys.stderr)
            sys.exit(1)

    print("=" * 100)
    print("DISPLAY-SKALA VOM ASSET AUF dnt-LW-eTRV-C")
    print("=" * 100)
    if customer_id:
        print(f"  Customer-ID:  {customer_id}")
    else:
        print(f"  Customer:     alle mit {CUSTOMER_ATTR}=true")
    print(f"  Filter:       Customer-Attribut {CUSTOMER_ATTR}")
    print(f"  Asset:        {ASSET_ATTR} (SERVER_SCOPE)")
    print(f"  Device:       Client-Attribut {DEVICE_ATTR}")
    print(f"  Fehlt:        {QUERY_PAYLOAD} (Display-Config abfragen)")
    print(f"  Abweichung:   {SET_COMMAND}xx (Skala-Bit setzen)")
    print(f"  Modus:        {'dry-run' if args.dry_run else 'senden'}")
    print(f"  Start:        {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print()

    if not args.dry_run and (not LNS_API_URL or not LNS_API_KEY):
        print("❌ LNS_API_URL / LNS_API_KEY fehlen in .env", file=sys.stderr)
        sys.exit(1)

    try:
        customers = customers_with_device_display(customer_id)
    except Exception as e:
        print(f"❌ {e}", file=sys.stderr)
        sys.exit(1)

    if not customers:
        print(f"Keine Customer mit {CUSTOMER_ATTR}=true gefunden.")
        sys.exit(0)

    print()
    try:
        rows = fetch_asset_rows(customers)
    except Exception as e:
        print(f"❌ {e}", file=sys.stderr)
        sys.exit(1)

    matched = collect_matching_assets(rows)
    invalid = [a for a in matched if a["value"] is None]
    matched = [a for a in matched if a["value"] is not None]
    print(f"✅ {len(matched)} Assets mit gültigem {ASSET_ATTR}")
    if invalid:
        print(f"⚠️  {len(invalid)} Assets mit ungültigem {ASSET_ATTR} übersprungen")

    if args.max is not None:
        matched = matched[: args.max]
        print(f"   Testlauf: erste {len(matched)} Assets")
    print()

    stats = {
        "assets": len(matched),
        "devices": 0,
        "query": 0,
        "set": 0,
        "ok_match": 0,
        "skip": 0,
        "conflict": 0,
        "fail": 0,
        "no_device": 0,
    }
    csv_rows: List[Dict[str, Any]] = []
    seen_devices: Dict[str, bool] = {}

    for index, asset in enumerate(matched, start=1):
        asset_id = asset["id"]
        path = get_asset_hierarchy_path(asset_id)
        wanted = bool(asset["value"])
        print(f"[{index}/{len(matched)}] {path}")
        print(f"   Asset-Skala: {'Skala' if wanted else 'Grad'} ({ASSET_ATTR}={wanted})")

        devices = etrv_c_on_asset(asset_id)
        if not devices:
            print("   — kein dnt-LW-eTRV-C")
            stats["no_device"] += 1
            csv_rows.append(
                {
                    "path": path,
                    "asset_id": asset_id,
                    "asset_name": asset["name"],
                    "asset_label": asset["label"],
                    "asset_scale": wanted,
                    "device_id": "",
                    "device_name": "",
                    "device_label": "",
                    "device_type": "",
                    "display_options": "",
                    "device_scale": "",
                    "action": "kein eTRV-C",
                    "payload": "",
                    "status": "skip",
                }
            )
            print()
            continue

        for device in devices:
            device_id = _entity_id(device) or ""
            stats["devices"] += 1
            display = device_display(device)
            print(f"   Gerät: {display} ({device.get('type')})")

            if device_id in seen_devices:
                previous = seen_devices[device_id]
                if previous != wanted:
                    print("      ⚠️  anderes Asset hat eine abweichende Skala, übersprungen")
                    stats["conflict"] += 1
                    action = "Konflikt"
                    payload = ""
                    status = "conflict"
                    device_scale = ""
                    options_text = ""
                else:
                    print("      — bereits verarbeitet")
                    stats["skip"] += 1
                    action = "bereits verarbeitet"
                    payload = ""
                    status = "skip"
                    device_scale = ""
                    options_text = ""
                csv_rows.append(
                    {
                        "path": path,
                        "asset_id": asset_id,
                        "asset_name": asset["name"],
                        "asset_label": asset["label"],
                        "asset_scale": wanted,
                        "device_id": device_id,
                        "device_name": device.get("name") or "",
                        "device_label": device_label(device),
                        "device_type": device.get("type") or "",
                        "display_options": options_text,
                        "device_scale": device_scale,
                        "action": action,
                        "payload": payload,
                        "status": status,
                    }
                )
                continue

            seen_devices[device_id] = wanted
            present, raw_options = get_client_attribute(device_id, DEVICE_ATTR)
            options_text = "" if raw_options is None else str(raw_options)
            parsed = parse_display_options(raw_options) if present else None

            if not present or parsed is None:
                reason = (
                    f"{DEVICE_ATTR} fehlt"
                    if not present
                    else f"{DEVICE_ATTR} unlesbar"
                )
                print(f"      {reason} → Abfrage {QUERY_PAYLOAD}")
                ok = send_lns_downlink(device_id, QUERY_PAYLOAD, dry_run=args.dry_run)
                stats["query"] += 1
                if not ok:
                    stats["fail"] += 1
                csv_rows.append(
                    {
                        "path": path,
                        "asset_id": asset_id,
                        "asset_name": asset["name"],
                        "asset_label": asset["label"],
                        "asset_scale": wanted,
                        "device_id": device_id,
                        "device_name": device.get("name") or "",
                        "device_label": device_label(device),
                        "device_type": device.get("type") or "",
                        "display_options": options_text,
                        "device_scale": "",
                        "action": reason,
                        "payload": QUERY_PAYLOAD,
                        "status": "ok" if ok else "fail",
                    }
                )
                continue

            current = bool(parsed["en_legacy_temp_scale"])
            print(
                f"      displayOptions: Skala={'an' if current else 'aus'}, "
                f"Farbe={'invertiert' if parsed['color_inversion'] else 'normal'}, "
                f"Orientierung={parsed['orientation']}°"
            )

            if current == wanted:
                print("      ✅ entspricht dem Asset, nichts senden")
                stats["ok_match"] += 1
                csv_rows.append(
                    {
                        "path": path,
                        "asset_id": asset_id,
                        "asset_name": asset["name"],
                        "asset_label": asset["label"],
                        "asset_scale": wanted,
                        "device_id": device_id,
                        "device_name": device.get("name") or "",
                        "device_label": device_label(device),
                        "device_type": device.get("type") or "",
                        "display_options": options_text,
                        "device_scale": current,
                        "action": "bereits gleich",
                        "payload": "",
                        "status": "ok",
                    }
                )
                continue

            payload = encode_display_config(
                parsed["orientation"],
                bool(parsed["color_inversion"]),
                wanted,
            )
            print(
                f"      Abweichung: Device={'Skala' if current else 'Grad'} → "
                f"Asset={'Skala' if wanted else 'Grad'} → {payload}"
            )
            ok = send_lns_downlink(device_id, payload, dry_run=args.dry_run)
            stats["set"] += 1
            if not ok:
                stats["fail"] += 1
            csv_rows.append(
                {
                    "path": path,
                    "asset_id": asset_id,
                    "asset_name": asset["name"],
                    "asset_label": asset["label"],
                    "asset_scale": wanted,
                    "device_id": device_id,
                    "device_name": device.get("name") or "",
                    "device_label": device_label(device),
                    "device_type": device.get("type") or "",
                    "display_options": options_text,
                    "device_scale": current,
                    "action": "Skala setzen",
                    "payload": payload,
                    "status": "ok" if ok else "fail",
                }
            )
        print()

    dry = " (dry-run)" if args.dry_run else ""
    print("=" * 100)
    print("ZUSAMMENFASSUNG")
    print("=" * 100)
    print(f"  Assets mit Attribut:         {stats['assets']}")
    print(f"  Assets ohne eTRV-C:          {stats['no_device']}")
    print(f"  eTRV-C geprüft:              {stats['devices']}")
    print(f"  Bereits gleich:              {stats['ok_match']}")
    print(f"  Abfrage {QUERY_PAYLOAD}:               {stats['query']}{dry}")
    print(f"  Skala setzen {SET_COMMAND}:            {stats['set']}{dry}")
    print(f"  Übersprungen:                {stats['skip']}")
    print(f"  Konflikte:                   {stats['conflict']}")
    print(f"  Fehler:                      {stats['fail']}")
    print("=" * 100)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    scope = (customer_id or "all")[:8]
    export_path = Path(
        args.export or f"output/display_legacy_temp_scale_{scope}_{timestamp}.csv"
    )
    export_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "path",
        "asset_id",
        "asset_name",
        "asset_label",
        "asset_scale",
        "device_id",
        "device_name",
        "device_label",
        "device_type",
        "display_options",
        "device_scale",
        "action",
        "payload",
        "status",
    ]
    with export_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(csv_rows)
    print(f"\n✅ CSV: {export_path} ({len(csv_rows)} Zeilen)")

    if stats["fail"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
