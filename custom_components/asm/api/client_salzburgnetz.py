"""Salzburg Netz API client.

Facts, taken from the operator's own description of the interface ("Beschreibung
für die Verwendung der API (Programmierschnittstelle) des Serviceportals der
Salzburg Netz GmbH", six pages, published next to the service portal) and from
live probes of the API:

* Base is ``https://api.salzburgnetz.at/api/v1/<category>`` and **every** call is
  a POST - the document says so explicitly.
* Authentication is a personal API key in ``Authorization: Bearer …``. It is
  created in the service portal, can be limited to a validity period of up to two
  years, and opens exactly the customer numbers the account has rights for.
* The body carries ``GPNR`` (the 8-digit customer number, starting with "1"),
  ``ZP`` (the 33-character metering point starting with "AT", or a 10-digit
  facility number starting with "003"), the optional dates ``AB`` and ``BIS`` and
  the optional ``FORMAT`` (``json``, ``csv`` or ``xml``; json is the default).
* Categories: ``profile``, ``profile_eg``, ``anlage``, ``equipment``, ``partner``,
  ``readings``, ``vkonto``, ``consumption``. A load profile can only be read per
  metering point, and at most three years back; the other categories can also be
  read per customer number.
* Load profile data is updated **once a day**. The document suggests reading it
  between 10:00 and 12:00 and asks explicitly not to query the same period more
  than once a day - which is why this adapter caches a period for the rest of the
  day, and why the token is checked once a day instead of on every poll.
* Errors are RFC 7807 style: ``application/problem+json`` with ``error``,
  ``status`` and ``detail``. Verified live: a rejected key answers
  ``401 {"error": "Unauthorized", "detail": "API-Token ist abgelaufen oder ungültig."}``,
  and a refused date ``400 {"error": "Überprüfung fehlgeschlagen/Validation failed",
  "details": "BIS darf nicht in der Zukunft liegen."}`` (``application/json``).

**The shape of a successful response is not documented.** The document shows its
example output as a CSV table - ``Datum;Uhrzeit;UTC;Zählpunktbezeichnung;OBIS;OBIS
Kurzbeschreibung;Wert;Einheit;Qualität Beschreibung``, 15-minute values in kWh
with a decimal comma - and the JSON variant, which is the default of the API, is
shown nowhere public: the portal's FAQ is not public, and ``/docs`` and
``/openapi.json`` do not exist. Everything that reads a response is therefore
written to be tolerant instead of clever:

* :func:`_records` finds the list of records inside whatever the API wraps it in:
  a bare list, a ``data``/``values``/``items`` envelope, a columns-and-rows table,
  or even the documented CSV lines as an array of strings.
* :func:`_lookup` matches field names case, space and umlaut insensitively against
  the names of the documented CSV columns and their English equivalents.
* :func:`_record_timestamp` accepts a full ISO timestamp as well as the documented
  ``Datum`` + ``Uhrzeit`` + ``UTC`` triplet.
* :func:`_harvest_metering_points` digs the 33-character metering points out of any
  structure, so the discovery still works if the ``/anlage`` answer changes.

A shape that none of these recognise yields an empty result plus a warning rather
than a wrong number, and the metering point numbers can always be entered by hand.

Verified live (2026-10): the JSON answer is a bare list of records with the keys
of the CSV columns (``Datum`` "12.10.2026", ``Uhrzeit`` "00:00:00", ``UTC`` "+2",
``OBIS`` "1-1:1.9.0 P.01", ``Wert`` "0,322…", ``Einheit`` "kWh"). ``Uhrzeit`` is
the **start** of the quarter hour: a day runs from 00:00:00 to 23:45:00, 96 values.
``BIS`` is inclusive, and an ``AB`` more than three years back is refused with
HTTP 400 ("AB darf nicht länger als 3 Jahre zurückliegen."). So is a ``BIS`` after
the current date in UTC (2026-11), which is still the day before for an hour after
midnight in Vienna, two in summer.

Verified live (2026-11): ``/anlage`` answers ``{"PartnerNr": …, "Vertraege": […]}``
with one row per contract and device of a metering point, ended contracts
included (for instance those at an earlier address). A row carries ``Zählpunkt``,
``Sparte`` ("Strom", "Gas"), ``Produkt``, ``Anlagenart`` ("Photovoltaik Anlage" or
empty), ``Adresse_der_Anlage`` as one text, ``Vertragsbeginn`` and
``Vertragsende`` as "YYYYMMDD" ("99991231" for no end), ``Anlage_ist_aktiv``
("X" or empty) and ``Gerätenummer``. A metering point can have several rows: an
earlier contract, or a second device.

The consumption and feed-in registers therefore also carry their quarter hours as
``intervals``, with a ``statistic_id`` (``asm:<Zählpunkt>_consumption``): statistics.py
imports them into Home Assistant's long-term statistics with their real timestamps,
which is what the Energy dashboard uses - the entity itself only shows the most
recent quarter hour of a load profile that is published once a day. The first
import reads the history three months at a time from ``history_start`` on, as far
back as the entry's history setting says (one year by default; the API would
accept three, but it refuses requests when too many arrive). Those reads are not
cached: each period is read once.

Each poll reads the last few days again (the re-read setting), because the operator
can deliver a day as placeholders first and its measured values later; the
statistics import corrects the days of the poll.
"""
from __future__ import annotations

import logging
import re
import time
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone, tzinfo
from email.utils import parsedate_to_datetime
from typing import Any

import requests

from .base import SmartmeterClient
from .errors import (
    SmartmeterConnectionError,
    SmartmeterError,
    SmartmeterLoginError,
    SmartmeterQueryError,
)

LOGGER = logging.getLogger(__name__)

BASE_URL = "https://api.salzburgnetz.at/api/v1"
ANLAGE_URL = f"{BASE_URL}/anlage"
EQUIPMENT_URL = f"{BASE_URL}/equipment"

REQUEST_TIMEOUT = 30

# How long a category is not requested after an HTTP 429 without a Retry-After
# header. Verified live (2026-11-07): the limit is counted per category -
# ``/equipment`` was refused while ``/profile_eg`` answered - and a refusal of
# ``/equipment`` asked for a wait until midnight UTC, in a header spelled
# "Retry--After".
THROTTLE_PAUSE = timedelta(minutes=10)
# The longest pause a Retry-After header can ask for.
THROTTLE_PAUSE_MAX = timedelta(hours=24)
# The longest pause a request waits out before it is sent, and how often one request
# does. Verified live (2026-11-08): ``/profile_eg`` answered ten requests within a
# minute, refused the eleventh and asked for a wait of 41 seconds. After about 25
# requests for one metering point in a day it asked for a wait until midnight UTC,
# as ``/equipment`` does; that pause is not waited out.
THROTTLE_WAIT_MAX = timedelta(minutes=1)
THROTTLE_WAIT_ATTEMPTS = 3
# The response headers of an HTTP 429 that are logged: those about the limit.
_LIMIT_HEADER_PARTS = ("retry", "limit")

# The pauses after an HTTP 429: customer number -> what pauses (_pause_key) -> end
# of the pause. They outlive the client, so a reload of the entry does not send the
# refused requests again.
_THROTTLED_UNTIL: dict[str, dict[str, datetime]] = {}

# The API can answer in json, csv or xml; json is its own default and the only one
# this adapter reads.
DATA_FORMAT = "json"

# The documented example is a 15-minute load profile in kWh.
INTERVAL_MINUTES = 15

# The two load profile categories. While a metering point is a member of an energy
# community (Energiegemeinschaft), ``profile_eg`` holds its own measured total ("G.01"
# without a community) next to the community's rows, and ``profile`` only what is
# left after the community's share ("P.01", "Restverbrauch/-einspeisung"). Outside a
# membership, ``profile_eg`` has no rows and ``profile`` holds the measured total.
# Verified live (2026-11-09) on a metering point that joined a community: before that
# day ``profile``'s "P.01" matched the grid meter, from that day on "G.01" did.
PROFILE_URLS = {name: f"{BASE_URL}/{name}" for name in ("profile", "profile_eg")}

# Load profiles exist for electricity metering points only: the API refuses any other
# (gas) with HTTP 400 "ZP muss genau 33 Zeichen lang sein und mit 'AT004000'
# beginnen.", also for ``readings``. Their meter readings are therefore asked for the
# customer number as a whole and picked by metering point.
# Verified live (2026-12-09): that returns the gas meter's readings, earlier ones too.
READINGS_URL = f"{BASE_URL}/readings"
_ELECTRICITY_PREFIX = "AT004000"
# The billed energy of every billing period, in kWh, for the customer number as a whole.
# Verified live (2026-12-09): {"PartnerNr": …, "Zaehlpunkte": [{"Zählpunkt", "Datum_von",
# "Datum_bis" (both "DD.MM.YYYY"), "Art_der_Energiedaten" ("Gesamtverbrauch Gas"),
# "Wert" ("1234,0000000"), "Einheit" ("kWh")}]}. Ended contracts of an earlier address
# are listed too, with their own metering point.
CONSUMPTION_URL = f"{BASE_URL}/consumption"
GAS_ENERGY_REGISTER = "gas_energy"
GAS_DEVICE_MODEL = "Salzburg Netz gas meter (meter readings)"
GAS_REGISTER = "7-0:3.0.0"
# Units of a gas meter reading as _normalise leaves them: it drops the "³" of "m³".
_VOLUME_UNITS = ("", "m", "m3")

# How many days before today a poll reads as well. The operator can deliver a day
# as placeholders first (zeros marked "Ersatzwert nicht belastbar" or "Wert ist
# nicht vorhanden") and its measured values a day or more later; the statistics
# import corrects the days a poll reads. At least two: a day is published on the
# day after, and the first poll of that day can run before the publication, so
# with one day it would never be read again.
DEFAULT_REREAD_DAYS = 3
MIN_REREAD_DAYS = 2
MAX_REREAD_DAYS = 14

# How far back the first statistics import of a metering point reads.
HISTORY_NONE = "none"
HISTORY_MONTH = "month"
HISTORY_YEAR = "year"
HISTORY_MAXIMUM = "maximum"
HISTORY_CHOICES = (HISTORY_NONE, HISTORY_MONTH, HISTORY_YEAR, HISTORY_MAXIMUM)
DEFAULT_HISTORY = HISTORY_YEAR

# How the metering point should be described in Home Assistant.
DEVICE_MODEL = "Salzburg Netz load profile (15 min)"
GRID_OPERATOR = "Salzburg Netz GmbH"

# 33 characters: "AT" plus 31 digits. The 10-digit variant is a facility number.
_METERING_POINT = re.compile(r"^AT\d{31}$")
_FACILITY = re.compile(r"^003\d{7}$")

# Field names, in the spelling of the documented CSV columns and of the obvious
# English equivalents. Matching folds case, spaces, punctuation and umlauts, so
# "Qualität Beschreibung" and "qualitaet_beschreibung" are the same name.
_OBIS_FIELDS = ("obis", "obisCode", "obisNummer", "obisKennzahl", "kennzahl", "code")
_DESCRIPTION_FIELDS = ("obisKurzbeschreibung", "obisBeschreibung", "kurzbeschreibung",
                       "beschreibung", "bezeichnung", "description", "name")
_UNIT_FIELDS = ("einheit", "unit", "mengeneinheit", "uom")
_VALUE_FIELDS = ("wert", "value", "messwert", "menge", "energie", "verbrauch",
                 "quantity", "amount", "kwh")
_QUALITY_FIELDS = ("qualitaetBeschreibung", "qualitaet", "quality", "status",
                   "qualitaetsbeschreibung", "guete")
_STAMP_FIELDS = ("zeitpunkt", "timestamp", "zeitstempel", "datetime",
                 "zeitpunktErfassung", "valuedate", "wertedatum")
_DATE_FIELDS = ("datum", "date", "tag", "von", "ab", "start", "beginn")
_TIME_FIELDS = ("uhrzeit", "zeit", "time", "vonzeit", "beginnzeit")
_OFFSET_FIELDS = ("utc", "utcOffset", "zeitzone", "zone", "offset", "utcZone")

_METERING_POINT_FIELDS = ("zaehlpunktnummer", "zaehlpunkt", "zaehlpunktbezeichnung",
                          "zp", "meteringPoint", "meteringPointId", "messpunkt")
_FACILITY_FIELDS = ("anlagennummer", "anlage", "anlagennr", "facility",
                    "facilityNumber")
_NAME_FIELDS = ("zaehlpunktName", "anlagename", "anlagenbezeichnung", "bezeichnung",
                "name")
_TYPE_FIELDS = ("zaehlpunktAnlagentyp", "anlagentyp", "anlagenart", "verbrauchsart",
                "typ", "art")
_STREET_FIELDS = ("strasse", "strassenname", "street", "adresse", "address")
_ZIP_FIELDS = ("postleitzahl", "plz", "zip", "postalCode")
_CITY_FIELDS = ("ort", "stadt", "city", "gemeinde", "ortschaft")
_ADDRESS_CONTAINERS = ("verbrauchsstelle", "adresse", "address", "anschrift",
                       "standort", "anlagenadresse", "liegenschaft")

# The contract rows of an /anlage answer: contract key -> field names.
_CONTRACT_FIELDS = (
    ("sparte", ("sparte",)),
    ("anlagenart", ("anlagenart",)),
    ("produkt", ("produkt",)),
    ("adresse", ("adresseDerAnlage",)),
    ("geraet", ("geraetenummer",)),
)
_CONTRACT_START_FIELDS = ("vertragsbeginn",)
_CONTRACT_END_FIELDS = ("vertragsende",)
_ACTIVE_FIELD = "anlageistaktiv"
# What a metering point's description takes from one contract row.
_DESCRIPTIVE_KEYS = ("zaehlpunktName", "zaehlpunktAnlagentyp", "verbrauchsstelle")

_METER_NUMBER_FIELDS = ("zaehlernummer", "zaehlernr", "geraetenummer", "geraetenr",
                        "meternumber", "serialnumber", "serial", "equipmentNumber",
                        "deviceId", "nummer")
_METER_TYPE_FIELDS = ("smartTyp", "zaehlertyp", "geraetetyp", "meteringType",
                      "typtext", "typ", "bauart", "modell", "model")
_MANUFACTURER_FIELDS = ("hersteller", "manufacturer", "marke", "brand")
_DEVICE_KIND_FIELDS = ("geraeteart",)
_SMART_FIELDS = ("istSmart", "smarterZaehler")
_EXTRA_EQUIPMENT_FIELDS = (("eichjahr", "eichjahr"), ("baujahr", "baujahr"),
                           ("zulassungsnummer", "zulassungsnummer"),
                           ("zaehlpunktAnlagentyp", "zaehlpunktAnlagentyp"))

# Envelope keys a wrapper is likely to use, and the keys of a table style answer.
_ENVELOPE_KEYS = ("data", "values", "werte", "value", "result", "results", "items",
                  "records", "entries", "rows", "messwerte", "lastprofile",
                  "profile", "liste", "list")
_COLUMN_KEYS = ("columns", "column", "header", "headers", "spalten", "felder")
_ROW_KEYS = ("rows", "zeilen", "data", "records", "entries", "werte", "values")

# Energy units, as reported by the documented example ("kWh").
_UNIT_FACTORS = {"wh": 1.0, "kwh": 1000.0, "mwh": 1_000_000.0, "gwh": 1_000_000_000.0}

# The long-term statistics of the registers that are energy counters (statistics.py):
# OBIS code -> (statistic id suffix, label), as for E-Werk Gösting.
STATISTIC_SOURCE = "asm"
_STATISTIC_REGISTERS = {
    "1-1:1.9.0": ("consumption", "Consumption"),
    "1-1:2.9.0": ("production", "Production"),
}

# How far back the API accepts an AB date. The history starts a day later, so a
# read that begins on that day is not refused while the day changes.
HISTORY_YEARS = 3

# How far back the first statistics import reads by default (HISTORY_YEAR): one
# year, five reads. The API would hand out three (HISTORY_MAXIMUM), but it
# refuses requests when too many arrive.
IMPORT_YEARS = 1

# How many calendar months a history read asks for in one request. Three months of
# profile_eg (six registers per quarter hour, 21 MB) were answered in 8 s; thirteen
# were refused with HTTP 400 after 43 s (2026-11).
HISTORY_MONTHS_PER_READ = 3

# The suffix after the register ("1-1:1.9.0 G.01"). In ``profile_eg``, "G.01" with
# no energy community named is the metering point's measured total; the other
# suffixes and the rows of a community are its shares (seen 2026-11). It does not
# change which register is meant.
_OBIS_SUFFIX = re.compile(r"[\s_-]*[A-Z]\.\d+$")
_OWN_TOTAL_SUFFIX = " G.01"
_COMMUNITY_FIELDS = ("idDerEnergiegemeinschaft", "nameDerEnergiegemeinschaft")


def _normalise(value: Any) -> str:
    """Fold a key or a label so that it can be compared.

    Lower case, umlauts written out, everything that is not a letter or a digit
    removed - "Qualität Beschreibung" becomes "qualitaetbeschreibung".
    """
    if value is None:
        return ""
    text = str(value).strip().lower()
    for source, target in (("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss")):
        text = text.replace(source, target)
    return re.sub(r"[^a-z0-9]", "", text)


# Folded once, so that the address lookup does not refold them per record.
_ADDRESS_CONTAINER_KEYS = tuple(_normalise(name) for name in _ADDRESS_CONTAINERS)


def _vienna() -> tzinfo:
    """Return the operator's timezone, falling back to UTC without tzdata.

    Home Assistant always ships tzdata; the fallback only keeps a bare interpreter
    usable.
    """
    try:
        from zoneinfo import ZoneInfo

        return ZoneInfo("Europe/Vienna")
    except Exception:  # noqa: BLE001 - missing tzdata is not a fatal error here
        return timezone.utc


def _today() -> date:
    """Return the current date in the operator's timezone."""
    return datetime.now(_vienna()).date()


def _api_today() -> date:
    """Return the latest date the API accepts as ``BIS``: the current date in UTC."""
    return datetime.now(timezone.utc).date()


def _scalar(value: Any) -> str:
    """Return a text value for a scalar, and an empty string for anything else.

    Responses are read tolerantly, so a lookup can land on the wrong key; a nested
    object there must produce no value rather than a stringified dictionary.
    """
    if value is None or isinstance(value, (dict, list, tuple, set, bool)):
        return ""
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).strip()


def _number(value: Any) -> float | None:
    """Return a value as a float, accepting the decimal comma of the API."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, str):
        return None

    text = value.replace("\u00a0", "").strip()
    if not text:
        return None
    negative = text.startswith("-")
    text = text.lstrip("+-").replace(" ", "")
    if "," in text and "." in text:
        # 1.234,56 and 1,234.56 both mean the same number: the last separator wins.
        if text.rfind(",") > text.rfind("."):
            text = text.replace(".", "").replace(",", ".")
        else:
            text = text.replace(",", "")
    else:
        text = text.replace(",", ".")
    try:
        return -float(text) if negative else float(text)
    except ValueError:
        return None


def _to_wh(value: float, unit: Any) -> float:
    """Convert an energy value to Wh.

    The documented example reports kWh, so a missing or unknown unit is read as
    kWh rather than as a wrong magnitude.
    """
    return value * _UNIT_FACTORS.get(_normalise(unit), 1000.0)


def _quality(value: Any) -> str:
    """Map the operator's quality text onto the integration's status vocabulary."""
    text = _normalise(value)
    if not text:
        return "VALID"
    if "ungueltig" in text or "invalid" in text:
        return "INVALID"
    if "gueltig" in text or "valid" in text:
        return "VALID"
    if any(token in text for token in ("ersatz", "geschaetzt", "estimated",
                                       "interpoliert", "prognose")):
        return "ESTIMATED"
    return "UNKNOWN"


def _normalise_obis(value: Any) -> str:
    """Return the register of an OBIS label.

    The API labels registers the way an Austrian load profile does, e.g.
    ``1-1:1.9.0 P.01`` for consumption and ``1-1:2.9.0 G.01`` for feed-in. The
    suffix does not change which register is meant, so it is dropped; a record
    without a register at all is not usable and yields an empty string.
    """
    text = str(value or "").strip().upper()
    if not text:
        return ""
    if re.match(r"^[0-9A-F]{1,2}-[0-9A-F]{1,2}:", text):
        return _OBIS_SUFFIX.sub("", text)
    if re.match(r"^\d{1,3}\.\d{1,3}\.\d{1,3}$", text):
        return text
    return ""


def _lookup(record: dict[str, Any], names: tuple[str, ...], default: Any = None) -> Any:
    """Return the first field of a record whose name matches one of ``names``."""
    folded = {_normalise(key): value for key, value in record.items()}
    for name in names:
        key = _normalise(name)
        if key in folded:
            value = folded[key]
            if value is not None and value != "":
                return value
    return default


def _parse_timestamp(value: Any) -> datetime | None:
    """Parse a timestamp, ISO or written the way the API documents it."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        # Epoch seconds or milliseconds.
        seconds = float(value)
        if abs(seconds) > 10_000_000_000:
            seconds /= 1000
        try:
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if not isinstance(value, str):
        return None

    text = value.strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        pass
    for pattern in ("%d.%m.%Y %H:%M:%S", "%d.%m.%Y %H:%M", "%d.%m.%Y",
                    "%d.%m.%y %H:%M:%S", "%d.%m.%y %H:%M", "%d.%m.%y"):
        try:
            return datetime.strptime(text, pattern)
        except ValueError:
            continue
    return None


def _parse_date(value: Any) -> datetime | None:
    """Parse a date, ISO or in the German spelling of the API."""
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    if not isinstance(value, str):
        return None

    text = value.strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        pass
    for pattern in ("%d.%m.%Y", "%d.%m.%y"):
        try:
            return datetime.strptime(text, pattern)
        except ValueError:
            continue
    return None


def _parse_time(value: Any) -> tuple[int, int, int] | None:
    """Parse a clock time, e.g. ``00:15:00``."""
    if isinstance(value, str):
        text = value.strip()
        for pattern in ("%H:%M:%S", "%H:%M"):
            try:
                parsed = datetime.strptime(text, pattern)
            except ValueError:
                continue
            return parsed.hour, parsed.minute, parsed.second
    return None


def _offset_from(value: Any) -> timedelta | None:
    """Return the UTC offset of the documented ``UTC`` column.

    The example carries ``+1`` for winter time; ``+01:00``, ``1`` and ``-2`` are
    read the same way.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return timedelta(hours=float(value))
    if not isinstance(value, str):
        return None

    match = re.match(r"^(?:UTC|GMT)?\s*([+-]?)(\d{1,2})(?::?(\d{2}))?$",
                     value.strip(), re.IGNORECASE)
    if not match:
        return None
    sign = -1 if match.group(1) == "-" else 1
    return sign * timedelta(hours=int(match.group(2)), minutes=int(match.group(3) or 0))


def _localise(moment: datetime, offset: timedelta | None) -> datetime:
    """Attach a timezone to a local wall clock time and return it in UTC."""
    if moment.tzinfo is not None:
        return moment.astimezone(timezone.utc)
    if offset is not None:
        return moment.replace(tzinfo=timezone(offset)).astimezone(timezone.utc)
    # No offset column: the timestamps are the operator's local time.
    return moment.replace(tzinfo=_vienna()).astimezone(timezone.utc)


def _record_timestamp(record: dict[str, Any]) -> datetime | None:
    """Return the timestamp of one record.

    Accepts a full timestamp field as well as the documented triplet of a local
    date, a local time and the UTC offset that applied on that day.
    """
    offset = _offset_from(_lookup(record, _OFFSET_FIELDS))

    stamp = _lookup(record, _STAMP_FIELDS)
    if stamp is not None:
        parsed = _parse_timestamp(stamp)
        if parsed is not None:
            return _localise(parsed, offset)

    day = _parse_date(_lookup(record, _DATE_FIELDS))
    if day is None:
        return None
    clock = _parse_time(_lookup(record, _TIME_FIELDS))
    if clock is not None:
        day = day.replace(hour=clock[0], minute=clock[1], second=clock[2])
    return _localise(day, offset)


def _csv_records(lines: list[str]) -> list[dict[str, Any]]:
    """Read records out of CSV lines.

    The API documents its output as a semicolon separated table, so a JSON array
    of those very lines is one of the shapes this adapter accepts.
    """
    rows = [line for line in (str(item).strip() for item in lines) if line]
    if len(rows) < 2:
        return []

    header = rows[0]
    delimiter = max((";", ",", "\t", "|"), key=header.count)
    columns = [column.strip() for column in header.split(delimiter)]
    if len(columns) < 2:
        return []

    records: list[dict[str, Any]] = []
    for row in rows[1:]:
        values = [value.strip() for value in row.split(delimiter)]
        if len(values) < len(columns):
            continue
        records.append(dict(zip(columns, values)))
    return records


def _table_records(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Zip a columns-and-rows style answer into records."""
    columns: list[str] | None = None
    for key, value in payload.items():
        if _normalise(key) in _COLUMN_KEYS and isinstance(value, list) \
                and value and all(isinstance(item, str) for item in value):
            columns = [str(item) for item in value]
            break
    if not columns:
        return []

    for key, value in payload.items():
        if _normalise(key) not in _ROW_KEYS or not isinstance(value, list):
            continue
        records = [
            dict(zip(columns, row))
            for row in value
            if isinstance(row, list) and len(row) >= len(columns)
        ]
        if records:
            return records
    return []


def _records_from_list(items: list[Any]) -> list[dict[str, Any]]:
    """Return the records of a list, whatever the items are."""
    dicts = [item for item in items if isinstance(item, dict)]
    if dicts:
        return dicts

    strings = [item for item in items if isinstance(item, str)]
    rows = _csv_records(strings)
    if rows:
        return rows

    for item in items:
        nested = _records(item)
        if nested:
            return nested
    return []


def _records(payload: Any, depth: int = 0) -> list[dict[str, Any]]:
    """Return the records of a response, whatever the API wrapped them in.

    Tried in this order: a bare list of records, a table of columns and rows, an
    envelope (``data``, ``values``, ``items``, …) and finally the first list of
    records anywhere in the payload.
    """
    if depth > 8:
        return []
    if isinstance(payload, list):
        return _records_from_list(payload)
    if not isinstance(payload, dict):
        return []

    table = _table_records(payload)
    if table:
        return table

    for key, value in payload.items():
        if _normalise(key) in _ENVELOPE_KEYS:
            found = _records(value, depth + 1)
            if found:
                return found

    for value in payload.values():
        if isinstance(value, (dict, list)):
            found = _records(value, depth + 1)
            if found:
                return found
    return []


def _is_metering_point(value: str) -> bool:
    """Return True for a 33-character metering point ("AT" plus 31 digits)."""
    return bool(_METERING_POINT.match(value))


def _is_facility(value: str) -> bool:
    """Return True for a 10-digit facility number starting with "003"."""
    return bool(_FACILITY.match(value))


def limit_reread_days(value: Any) -> int:
    """Return the configured re-read window in days, within its limits."""
    try:
        days = int(value)
    except (TypeError, ValueError):
        return DEFAULT_REREAD_DAYS
    return min(max(days, MIN_REREAD_DAYS), MAX_REREAD_DAYS)


def invalid_metering_points(value: Any) -> list[str]:
    """Return the entered values that are neither a metering point nor a facility."""
    return [
        item
        for item in normalise_metering_points(value)
        if not _is_metering_point(item) and not _is_facility(item)
    ]


def normalise_metering_points(value: Any) -> list[str]:
    """Return the metering points a user entered, cleaned and deduplicated."""
    if value is None:
        return []
    if isinstance(value, str):
        candidates = re.split(r"[,;\s]+", value)
    elif isinstance(value, (list, tuple, set)):
        candidates = [str(item) for item in value]
    else:
        return []

    result: list[str] = []
    for candidate in candidates:
        text = candidate.strip().upper()
        if text and text not in result:
            result.append(text)
    return result


def _iso_date(value: Any) -> str | None:
    """Return a date in the ISO form the API expects for ``AB`` and ``BIS``."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        parsed = _parse_date(value)
        if parsed is not None:
            return parsed.date().isoformat()
    return None


def _address_from(record: dict[str, Any]) -> dict[str, str]:
    """Return the address of a metering point, flat or nested."""
    source: dict[str, Any] = record
    for key, value in record.items():
        if isinstance(value, dict) and _normalise(key) in _ADDRESS_CONTAINER_KEYS:
            source = value
            break

    address: dict[str, str] = {}
    street = _scalar(_lookup(source, _STREET_FIELDS))
    if street:
        address["strasse"] = street
    zip_code = _scalar(_lookup(source, _ZIP_FIELDS))
    if zip_code:
        address["postleitzahl"] = zip_code
    city = _scalar(_lookup(source, _CITY_FIELDS))
    if city:
        address["ort"] = city
    return address


def _metering_point_id(record: dict[str, Any]) -> str:
    """Return the metering point or facility number a record describes."""
    for name in _METERING_POINT_FIELDS + _FACILITY_FIELDS:
        value = _lookup(record, (name,))
        if not isinstance(value, str):
            continue
        candidate = value.strip().upper()
        if _is_metering_point(candidate) or _is_facility(candidate):
            return candidate
    return ""


def _harvest_metering_points(payload: Any, depth: int = 0) -> dict[str, dict[str, Any]]:
    """Collect the metering points of an ``/anlage`` answer.

    This walks whatever came back and picks up every object that names a metering
    point or a facility number, so a changed structure still yields them. The
    name, type and address of an identifier come from its first occurrence with a
    current contract, else from its first one; the contract rows of all
    occurrences are collected in ``vertraege``, and ``aktiv`` tells whether one of
    them is current, where the rows say so.
    """
    found: dict[str, dict[str, Any]] = {}
    if depth > 8 or payload is None:
        return found

    if isinstance(payload, dict):
        identifier = _metering_point_id(payload)
        if identifier:
            found[identifier] = _metering_point_info(payload, identifier)
        values = payload.values()
    elif isinstance(payload, list):
        values = payload
    else:
        return found

    for value in values:
        if not isinstance(value, (dict, list)):
            continue
        for identifier, info in _harvest_metering_points(value, depth + 1).items():
            known = found.setdefault(identifier, {})
            if _contract_rank(info) < _contract_rank(known):
                for key in _DESCRIPTIVE_KEYS:
                    known.pop(key, None)
            contracts = known.get("vertraege", []) + info.get("vertraege", [])
            for key, item in info.items():
                known.setdefault(key, item)
            if contracts:
                known["vertraege"] = contracts

    if depth == 0:
        for info in found.values():
            states = [
                contract["aktiv"]
                for contract in info.get("vertraege", [])
                if "aktiv" in contract
            ]
            if states:
                info["aktiv"] = any(states)
    return found


def _contract_rank(info: Mapping[str, Any]) -> int:
    """Return how well the contracts of an occurrence describe its metering point.

    0 with a current contract, 1 without any contract state, 2 with ended ones only.
    """
    states = [
        contract["aktiv"] for contract in info.get("vertraege", []) if "aktiv" in contract
    ]
    if not states:
        return 1
    return 0 if any(states) else 2


def _metering_point_info(record: dict[str, Any], identifier: str) -> dict[str, Any]:
    """Return what a record says about one metering point."""
    info: dict[str, Any] = {"zaehlpunktnummer": identifier}

    name = _scalar(_lookup(record, _NAME_FIELDS))
    if name and name.upper() != identifier:
        info["zaehlpunktName"] = name

    kind = _scalar(_lookup(record, _TYPE_FIELDS))
    if kind:
        info["zaehlpunktAnlagentyp"] = kind

    address = _address_from(record)
    if address:
        info["verbrauchsstelle"] = address

    contract = _contract(record)
    if contract:
        info["vertraege"] = [contract]
    return info


def _contract_day(value: Any) -> str | None:
    """Return a contract date as an ISO date; None for none and for the open end."""
    parsed = _parse_date(_scalar(value))
    if parsed is None or parsed.year == 9999:
        return None
    return parsed.date().isoformat()


def _contract(record: dict[str, Any]) -> dict[str, Any]:
    """Return what a contract row of an ``/anlage`` answer says, or nothing.

    ``aktiv`` comes from the row's active flag, or without one from the end of
    the contract; ``ende`` is left out for a contract without an end.
    """
    contract: dict[str, Any] = {}
    for key, names in _CONTRACT_FIELDS:
        value = _scalar(_lookup(record, names))
        if value:
            contract[key] = value
    for key, names in (("beginn", _CONTRACT_START_FIELDS), ("ende", _CONTRACT_END_FIELDS)):
        day = _contract_day(_lookup(record, names))
        if day:
            contract[key] = day

    flags = [value for key, value in record.items() if _normalise(key) == _ACTIVE_FIELD]
    if flags:
        contract["aktiv"] = _scalar(flags[0]).upper() == "X"
    elif _lookup(record, _CONTRACT_START_FIELDS + _CONTRACT_END_FIELDS) is not None:
        contract["aktiv"] = contract.get("ende", "9999-12-31") >= _today().isoformat()
    return contract


def _pause_key(url: str, body: Mapping[str, Any]) -> str:
    """Return what a pause after an HTTP 429 applies to.

    Verified live (2026-11-08): the daily limit of a load profile is counted per
    metering point - one metering point's ``/profile_eg`` was refused while those
    of the others were answered - and that of ``/equipment`` per customer number.
    So a load profile pauses for its metering point, any other category as a whole.
    """
    if url in PROFILE_URLS.values():
        return f"{url} {body.get('ZP') or ''}".rstrip()
    return url


def _throttle_pause(headers: Mapping[str, str], now: datetime) -> timedelta:
    """Return how long to pause after an HTTP 429: as Retry-After asks, if it does.

    The header is found whatever its hyphens, because the API spells it
    "Retry--After".
    """
    value = next(
        (str(value).strip() for name, value in headers.items()
         if _normalise(name) == "retryafter"),
        "",
    )
    pause: timedelta | None = None
    if value.isdigit():
        pause = timedelta(seconds=int(value))
    elif value:
        try:
            moment = parsedate_to_datetime(value)
        except (TypeError, ValueError):
            moment = None
        if moment is not None and moment.tzinfo is not None:
            pause = moment - now
    if pause is None:
        return THROTTLE_PAUSE
    return min(max(pause, timedelta(seconds=1)), THROTTLE_PAUSE_MAX)


def _meter_record(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Return the record of the meter among a metering point's devices.

    Verified live (2026-11): a metering point can have a tariff clock next to its
    meter ("Geräteart" "TRE/Uhr" and "Zähler"). The smart device is taken, else
    the meter, else the first device.
    """

    def rank(record: dict[str, Any]) -> tuple[bool, bool]:
        smart = any(
            _scalar(_lookup(record, (name,))).upper() == "X" for name in _SMART_FIELDS
        )
        meter = _normalise(_lookup(record, _DEVICE_KIND_FIELDS)) == "zaehler"
        return not smart, not meter

    return min(records, key=rank)


def _equipment_info(payload: Any) -> dict[str, Any]:
    """Return the meter's details of an ``/equipment`` answer, read tolerantly."""
    records = _records(payload)
    record: dict[str, Any] | None = _meter_record(records) if records else None
    if record is None and isinstance(payload, dict):
        # A single device may well come back as a flat object rather than a list.
        record = payload
    if record is None:
        return {}

    info: dict[str, Any] = {}
    number = _scalar(_lookup(record, _METER_NUMBER_FIELDS))
    if number:
        info["geraetNumber"] = number
    kind = _scalar(_lookup(record, _METER_TYPE_FIELDS))
    if kind:
        info["smartMeterType"] = kind
    manufacturer = _scalar(_lookup(record, _MANUFACTURER_FIELDS))
    if manufacturer:
        info["hersteller"] = manufacturer
    for field, key in _EXTRA_EQUIPMENT_FIELDS:
        value = _scalar(_lookup(record, (field,)))
        if value and key not in info:
            info[key] = value
    return info


def _statistic_id(zaehlpunkt: str, register: str) -> str:
    """Return the id of a register's long-term statistic.

    The Zählpunkt in lower case, with every run of characters other than a-z and
    0-9 turned into one underscore, e.g.
    ``asm:at0040000573100000000000001234567_consumption``.
    """
    slug = re.sub(r"[^a-z0-9]+", "_", zaehlpunkt.lower()).strip("_")
    return f"{STATISTIC_SOURCE}:{slug}_{register}"


def _history_start(today: date, years: int = HISTORY_YEARS) -> date:
    """Return the day after the same day ``years`` years back.

    With the default, the oldest day whose load profile the API still hands out.
    """
    try:
        floor = today.replace(year=today.year - years)
    except ValueError:  # 29 February
        floor = today.replace(year=today.year - years, day=28)
    return floor + timedelta(days=1)


def _month_before(day: date) -> date:
    """Return the same day a month earlier, or the last day of a shorter month."""
    last_of_previous = day.replace(day=1) - timedelta(days=1)
    return last_of_previous.replace(day=min(day.day, last_of_previous.day))


def _import_start(today: date, history: str, reread_days: int) -> date:
    """Return the first day the first statistics import of a metering point reads.

    The days a poll reads are imported even without any history: they are the
    ones later polls correct.
    """
    window = today - timedelta(days=reread_days)
    if history == HISTORY_NONE:
        return window
    if history == HISTORY_MONTH:
        start = _month_before(today)
    elif history == HISTORY_MAXIMUM:
        start = _history_start(today, HISTORY_YEARS)
    else:
        start = _history_start(today, IMPORT_YEARS)
    return min(start, window)


def _add_statistics(
    reading: dict[str, Any], zaehlpunkt: str, name: str, history_start: date
) -> None:
    """Add the fields statistics.py imports to a consumption or feed-in reading.

    Its ``intervals`` are its quarter hours with their real start; statistics.py
    sums them per hour and only takes complete hours, so a day that is still
    being published is held back until it is complete. ``history_start`` is the
    first day of the first import, and no hour before it is corrected later.
    """
    register = _STATISTIC_REGISTERS.get(reading["obisCode"])
    if register is None:
        return
    suffix, label = register
    reading["statistic_id"] = _statistic_id(zaehlpunkt, suffix)
    # The facilities name no metering point, so the number tells their statistics apart.
    reading["statistic_name"] = f"{name} {label} ({zaehlpunkt})"
    reading["history_start"] = history_start.isoformat()
    reading["intervals"] = [
        {"start": entry["zeitpunkt"], "wh": entry["messwert"], "status": entry["status"]}
        for entry in reading["messwerte"]
    ]


def _is_own_total(record: dict[str, Any]) -> bool:
    """Return True for a ``profile_eg`` record of the metering point's measured total."""
    obis = _scalar(_lookup(record, _OBIS_FIELDS)).upper()
    return obis.endswith(_OWN_TOTAL_SUFFIX) and not any(
        _scalar(_lookup(record, (field,))) for field in _COMMUNITY_FIELDS
    )


def _measured(
    community: list[dict[str, Any]], standard: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Return the records of the measured total from both load profiles.

    The quarter hours ``profile_eg`` has rows for take its own total, the others
    ``profile``'s.
    """
    covered = {_record_timestamp(record) for record in community}
    return [record for record in community if _is_own_total(record)] + [
        record for record in standard if _record_timestamp(record) not in covered
    ]


def _lacks_days(records: list[dict[str, Any]], ab: str, bis: str) -> bool:
    """Return True when ``records`` have no row for a day of ``ab`` to ``bis``.

    Only the days up to yesterday count: a day is published on the day after.
    """
    days = {
        stamp.astimezone(_vienna()).date()
        for record in records
        if (stamp := _record_timestamp(record)) is not None
    }
    first = date.fromisoformat(ab)
    last = min(date.fromisoformat(bis), _today() - timedelta(days=1))
    return any(
        first + timedelta(days=offset) not in days
        for offset in range((last - first).days + 1)
    )


def _readings_from_profile(
    records: list[dict[str, Any]],
    zaehlpunkt: str | None = None,
    name: str | None = None,
    history_start: date | None = None,
) -> list[dict[str, Any]]:
    """Turn load profile records into the integration's reading contract.

    One reading per register (consumption, feed-in, …), each carrying every value
    of the requested period, oldest first - the sensor platform reports the most
    recent one and charts the rest. With the metering point given, the energy
    registers also carry what the long-term statistics import needs.
    ``history_start`` is the first day of a first import; without it, the default
    settings decide.
    """
    if history_start is None:
        history_start = _import_start(_today(), DEFAULT_HISTORY, DEFAULT_REREAD_DAYS)
    readings: dict[str, dict[str, Any]] = {}
    day_totals: dict[tuple[str, date], float] = {}

    for record in records:
        obis = _normalise_obis(_lookup(record, _OBIS_FIELDS))
        if not obis:
            continue
        stamp = _record_timestamp(record)
        if stamp is None:
            continue
        value = _number(_lookup(record, _VALUE_FIELDS))
        if value is None:
            continue

        unit = _lookup(record, _UNIT_FIELDS)
        wh = round(_to_wh(value, unit), 3)
        local_day = stamp.astimezone(_vienna()).date()
        day_totals[(obis, local_day)] = day_totals.get((obis, local_day), 0.0) + wh

        reading = readings.get(obis)
        if reading is None:
            reading = {
                "obisCode": obis,
                "name": _scalar(_lookup(record, _DESCRIPTION_FIELDS)),
                "wertetyp": "QUARTER_HOUR",
                "einheit": "Wh",
                "messwerte": [],
                "interval_minutes": INTERVAL_MINUTES,
                "source_format": DATA_FORMAT,
            }
            readings[obis] = reading

        entry: dict[str, Any] = {
            "zeitpunkt": stamp.isoformat(),
            "messwert": wh,
            "status": _quality(_lookup(record, _QUALITY_FIELDS)),
        }
        source_unit = _scalar(unit)
        if source_unit:
            entry["source_unit"] = source_unit
        reading["messwerte"].append((entry, local_day))

    for obis, reading in readings.items():
        values = sorted(reading["messwerte"], key=lambda item: item[0]["zeitpunkt"])
        for entry, local_day in values:
            total = day_totals.get((obis, local_day))
            if total is not None:
                entry["day_total_wh"] = round(total, 3)
        reading["messwerte"] = [entry for entry, _ in values]
        reading["records_read"] = len(values)
        if zaehlpunkt:
            _add_statistics(reading, zaehlpunkt, name or zaehlpunkt, history_start)
    return [readings[obis] for obis in sorted(readings)]


def _has_no_load_profile(identifier: str) -> bool:
    """Return True for a metering point that is not an electricity one."""
    return _is_metering_point(identifier) and not identifier.startswith(
        _ELECTRICITY_PREFIX
    )


def _gas_readings(
    records: list[dict[str, Any]], zaehlpunkt: str
) -> list[dict[str, Any]]:
    """Turn the ``readings`` rows of a gas metering point into one meter register.

    The values are cumulative meter readings in m³, usually one a year. The newest
    carries the consumption since the one before, if both are of the same meter.
    """
    values: list[dict[str, Any]] = []
    for record in records:
        if _scalar(_lookup(record, _METERING_POINT_FIELDS)).upper() != zaehlpunkt:
            continue
        day = _parse_date(_scalar(_lookup(record, ("ablesedatum",))))
        value = _number(_lookup(record, ("zaehlerstand",)))
        unit = _scalar(_lookup(record, ("masseinheit", "einheit")))
        if day is None or value is None or _normalise(unit) not in _VOLUME_UNITS:
            LOGGER.debug(
                "Salzburg Netz: unusable meter reading of %s (unit %r)", zaehlpunkt, unit
            )
            continue
        values.append(
            {
                "zeitpunkt": datetime(
                    day.year, day.month, day.day, tzinfo=_vienna()
                ).isoformat(),
                "messwert": value,
                "meter_number": _scalar(_lookup(record, ("geraetenummer",))),
            }
        )
    if not values:
        return []

    # On the day a meter is replaced, the new meter's lower value comes last.
    values.sort(key=lambda entry: (entry["zeitpunkt"], -entry["messwert"]))
    if len(values) > 1:
        previous, latest = values[-2:]
        if (
            latest["meter_number"] == previous["meter_number"]
            and latest["messwert"] >= previous["messwert"]
        ):
            latest["consumption_since_previous_m3"] = round(
                latest["messwert"] - previous["messwert"], 3
            )
    return [
        {
            "obisCode": GAS_REGISTER,
            "name": "Gas Meter Reading",
            "wertetyp": "METER_READ",
            "einheit": "m³",
            "messwerte": values,
        }
    ]


def _billed_periods(
    records: list[dict[str, Any]], zaehlpunkt: str
) -> list[dict[str, Any]]:
    """Return the billing periods of a gas metering point, oldest first.

    Rows of other metering points (an earlier address) are left out, and so is a
    period that is listed twice.
    """
    periods: dict[tuple[date, date], float] = {}
    for record in records:
        if _scalar(_lookup(record, _METERING_POINT_FIELDS)).upper() != zaehlpunkt:
            continue
        kind = _normalise(_lookup(record, ("artDerEnergiedaten",)))
        if kind and not kind.startswith("gesamtverbrauch"):
            continue
        start = _parse_date(_scalar(_lookup(record, ("datumVon",))))
        end = _parse_date(_scalar(_lookup(record, ("datumBis",))))
        value = _number(_lookup(record, ("wert",)))
        unit = _normalise(_lookup(record, _UNIT_FIELDS))
        if start is None or end is None or value is None or unit != "kwh" or end < start:
            continue
        periods[(start.date(), end.date())] = value
    return [
        {"from": start.isoformat(), "until": end.isoformat(), "kwh": value}
        for (start, end), value in sorted(periods.items(), key=lambda item: item[0][::-1])
    ]


def _with_billed_energy(
    readings: list[dict[str, Any]],
    periods: list[dict[str, Any]],
    zaehlpunkt: str,
    name: str,
) -> list[dict[str, Any]]:
    """Add the billed energy: attributes of the meter reading, and its statistic.

    The statistic reading has no ``obisCode``, so it gets no entity of its own.
    The conversion factor is only given when the newest bill ends on the day of the
    newest meter reading, so that both cover the same consumption.
    """
    latest = periods[-1]
    if readings:
        reading = readings[0]
        days = (date.fromisoformat(latest["until"]) - date.fromisoformat(latest["from"])).days + 1
        reading["billed_energy_kwh"] = latest["kwh"]
        reading["billed_from"] = latest["from"]
        reading["billed_until"] = latest["until"]
        reading["billed_kwh_per_day"] = round(latest["kwh"] / days, 2)
        newest = reading["messwerte"][-1]
        m3 = newest.get("consumption_since_previous_m3")
        if m3 and newest["zeitpunkt"][:10] == latest["until"]:
            reading["kwh_per_m3"] = round(latest["kwh"] / m3, 3)
    return [
        *readings,
        {
            "statistic_id": _statistic_id(zaehlpunkt, GAS_ENERGY_REGISTER),
            "statistic_name": f"{name} Gas Consumption ({zaehlpunkt})",
            "billed_periods": periods,
        },
    ]


class _TooManyRequests(SmartmeterConnectionError):
    """The API refused a request with HTTP 429."""


class SalzburgNetzClient(SmartmeterClient):
    """Client for the Salzburg Netz service portal API."""

    history_months_per_read = HISTORY_MONTHS_PER_READ

    def __init__(
        self,
        token: str | None,
        gpnr: str | None,
        metering_points: Any = None,
        password: str | None = None,
        *,
        reread_days: Any = None,
        history: str | None = None,
    ):
        # The API key is the credential, so it goes into the username slot of the
        # base class and never into the password one.
        super().__init__(token, None)
        self.token = (token or "").strip()
        self.gpnr = (gpnr or "").strip()
        self.metering_points = normalise_metering_points(metering_points)
        self.reread_days = limit_reread_days(reread_days)
        self.history = history if history in HISTORY_CHOICES else DEFAULT_HISTORY
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": (
                    "AustriaSmartmeter-HASS/1.2 "
                    "(+https://github.com/acdcnow/AustrianSmartMeter-for-Home-Assistant)"
                ),
            }
        )
        if self.token:
            self.session.headers["Authorization"] = f"Bearer {self.token}"

        # Everything below is deliberately cached by calendar day: the load profile
        # is published once a day and the operator asks for at most one query per
        # period per day.
        self._validated_on: date | None = None
        # After a failed listing of the facilities with entered metering points,
        # the moment it is tried again; until then those are read.
        self._listing_retry_at: datetime | None = None
        self._found: dict[str, dict[str, Any]] = {}
        self._device_details: dict[str, tuple[date, dict[str, Any]]] = {}
        self._profiles: dict[tuple[str, str, str], tuple[date, list[dict[str, Any]]]] = {}
        self._meter_reading_rows: tuple[date, list[dict[str, Any]]] | None = None
        self._consumption_rows: tuple[date, list[dict[str, Any]]] | None = None
        # After an HTTP 429 the category (its URL) is not requested until this
        # moment: every poll and every statistics import would hit it again.
        self._throttled_until = _THROTTLED_UNTIL.setdefault(self.gpnr, {})

    # -------------------------------------------------------------- session

    def is_logged_in(self) -> bool:
        """Return True once the key has been accepted on this day.

        After a failed listing of the facilities, the entered metering points are
        read without one until the listing is tried again.
        """
        if self._validated_on == _today():
            return True
        return (
            self._listing_retry_at is not None
            and datetime.now(timezone.utc) < self._listing_retry_at
        )

    def is_login_expired(self) -> bool:
        """Return True while the key has not been checked today.

        The data behind this API changes once a day, so the key is checked with the
        same rhythm instead of on every poll - which keeps a 60-minute scan
        interval down to one request per metering point per day.
        """
        return not self.is_logged_in()

    def _ensure_session(self) -> None:
        """Validate the key and refresh the metering points when that is due."""
        if not self.is_logged_in():
            self.login()

    def login(self):
        """Check the key and read the metering points - one request a day.

        Reading the facilities is the cheapest call that proves both the key and
        the customer number, and it is what the metering point discovery needs
        anyway. Without configured metering points a failure here is fatal; with
        them it is only a warning, because the numbers the user entered are used
        instead, with what the last listing said about them. The listing is then
        tried again after a pause, or once the API's own pause after an HTTP 429
        has ended.
        """
        if not self.gpnr:
            raise SmartmeterQueryError("No customer number (GPNR) configured.")

        try:
            payload = self._post(ANLAGE_URL, self._body())
        except SmartmeterLoginError:
            raise
        except SmartmeterError as err:
            if not self.metering_points:
                raise
            now = datetime.now(timezone.utc)
            self._listing_retry_at = max(
                now + THROTTLE_PAUSE, self._throttled_until.get(ANLAGE_URL, now)
            )
            LOGGER.warning(
                "Salzburg Netz: could not list the metering points of %s (%s); "
                "using the configured ones until %s",
                self.gpnr,
                err,
                f"{self._listing_retry_at.astimezone(_vienna()):%Y-%m-%d %H:%M:%S}",
            )
            return self

        self._found = _harvest_metering_points(payload)
        self._validated_on = _today()
        self._listing_retry_at = None
        LOGGER.debug(
            "Salzburg Netz: %s metering point(s) found for %s",
            len(self._found),
            self.gpnr,
        )
        return self

    # ----------------------------------------------------------------- http

    def _body(self, zaehlpunkt: str | None = None, ab: str | None = None,
              bis: str | None = None) -> dict[str, Any]:
        """Return the request body of a call.

        Only the fields that are used are sent: the API documents a mandatory
        customer number and metering point and optional dates, and an empty string
        would be a value of its own.
        """
        body: dict[str, Any] = {"GPNR": self.gpnr, "FORMAT": DATA_FORMAT}
        if zaehlpunkt:
            body["ZP"] = zaehlpunkt
        if ab:
            body["AB"] = ab
        if bis:
            body["BIS"] = bis
        return body

    def _post(self, url: str, body: dict[str, Any]) -> Any:
        """POST a request body and return the parsed response.

        A pause after an HTTP 429 that ends within THROTTLE_WAIT_MAX is waited out,
        at most THROTTLE_WAIT_ATTEMPTS times per request; during a longer one the
        request is not sent.
        """
        key = _pause_key(url, body)
        waits = 0
        while True:
            throttled_until = self._throttled_until.get(key)
            now = datetime.now(timezone.utc)
            if throttled_until is not None and now < throttled_until:
                if throttled_until - now > THROTTLE_WAIT_MAX:
                    raise SmartmeterConnectionError(
                        f"{key} not requested: the API refused it with HTTP 429, "
                        f"the next request goes out after "
                        f"{throttled_until.astimezone(_vienna()):%Y-%m-%d %H:%M:%S}"
                    )
                waits += 1
                # One second more, so that the API's window has surely passed.
                time.sleep((throttled_until - now).total_seconds() + 1)
                now = datetime.now(timezone.utc)
            try:
                return self._post_once(url, body, now, key)
            except _TooManyRequests:
                pause = self._throttled_until[key] - datetime.now(timezone.utc)
                if pause > THROTTLE_WAIT_MAX or waits == THROTTLE_WAIT_ATTEMPTS:
                    raise

    def _post_once(
        self, url: str, body: dict[str, Any], now: datetime, key: str
    ) -> Any:
        """POST a request body once and return the parsed response.

        An HTTP 429 pauses ``key`` (_pause_key).
        """
        try:
            response = self.session.request(
                "POST", url, json=body, timeout=REQUEST_TIMEOUT
            )
        except requests.exceptions.RequestException as err:
            raise SmartmeterConnectionError(f"Request to {url} failed: {err}") from err

        if response.status_code in (200, 201):
            try:
                return response.json()
            except ValueError as err:
                snippet = " ".join(response.text.split())[:200]
                raise SmartmeterConnectionError(
                    f"{url} returned a non-JSON response "
                    f"(HTTP {response.status_code}): {snippet!r}"
                ) from err

        # Errors are RFC 7807 style ("application/problem+json") with `error`,
        # `status` and `detail`, and a refused date has its reason in `details` -
        # checked against the live API.
        detail = ""
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if isinstance(payload, dict):
            detail = str(
                payload.get("detail")
                or payload.get("details")
                or payload.get("message")
                or payload.get("error")
                or ""
            )

        text = f"{url} returned HTTP {response.status_code}"
        if detail:
            text = f"{text}: {detail}"

        if response.status_code == 401:
            raise SmartmeterLoginError(
                "The Salzburg Netz API key was rejected "
                f"({detail or 'expired or invalid'}). Create a new key in the "
                "service portal under Mein Benutzerkonto."
            )
        if response.status_code == 403:
            raise SmartmeterQueryError(
                f"{text} (the key has no rights for this customer number)"
            )
        if response.status_code == 429:
            # Verified live: "Maximale Anzahl an Abfragen je 24 Stunden
            # überschritten."
            pause = _throttle_pause(response.headers, now)
            self._throttled_until[key] = now + pause
            limit_headers = {
                name: value
                for name, value in response.headers.items()
                if any(part in name.lower() for part in _LIMIT_HEADER_PARTS)
            }
            log = LOGGER.debug if pause <= THROTTLE_WAIT_MAX else LOGGER.warning
            log(
                "Salzburg Netz refused %s with HTTP 429 (%s, headers %s); it is not "
                "requested before %s",
                key,
                detail or "no detail",
                limit_headers or "without limit headers",
                f"{self._throttled_until[key].astimezone(_vienna()):%Y-%m-%d %H:%M:%S}",
            )
            raise _TooManyRequests(f"{text} (too many requests, retry later)")
        if response.status_code in (400, 404, 422):
            raise SmartmeterQueryError(text)
        raise SmartmeterConnectionError(text)

    # ------------------------------------------------------- metering points

    def metering_points_to_read(self) -> list[str]:
        """Return the metering points to read.

        Entered metering points are the only ones read: the facilities of a
        customer number also list those of ended contracts, for instance at an
        earlier address. Without any entered, the found ones are read, except
        those whose contracts have all ended.
        """
        if self.metering_points:
            return list(self.metering_points)
        return [
            identifier
            for identifier, info in self._found.items()
            if info.get("aktiv") is not False
        ]

    def describe_metering_points(self) -> dict[str, dict[str, Any]]:
        """Return the found and the entered metering points with what the API says.

        That is what the facilities said at the last login, so no request is sent.
        """
        identifiers = list(self._found)
        identifiers += [item for item in self.metering_points if item not in identifiers]
        return {
            identifier: dict(self._found.get(identifier) or {})
            for identifier in identifiers
        }

    def _device_details_for(self, identifier: str) -> dict[str, Any]:
        """Return the device details of a metering point, cached for the day.

        The details are a bonus: a metering point stays usable when the category
        is not available for it. A read that is refused or not answered is tried
        again with the next poll, and until then the last details stay.
        """
        cached = self._device_details.get(identifier)
        if cached is not None and cached[0] == _today():
            return cached[1]
        try:
            details = _equipment_info(self._post(EQUIPMENT_URL, self._body(identifier)))
        except SmartmeterConnectionError as err:
            LOGGER.debug("Salzburg Netz: no device details for %s yet: %s", identifier, err)
            return cached[1] if cached is not None else {}
        except SmartmeterError as err:
            LOGGER.debug("Salzburg Netz: no device details for %s: %s", identifier, err)
            details = {}
        self._device_details[identifier] = (_today(), details)
        return details

    def zaehlpunkte(self) -> list[dict[str, Any]]:
        """Return the metering points of the customer number."""
        self._ensure_session()
        identifiers = self.metering_points_to_read()
        if not identifiers:
            raise SmartmeterQueryError(
                "No metering points could be determined: the facilities of the "
                "customer number list no current one. Enter the 33-character "
                "metering point numbers in the integration's options."
            )

        metering_points: list[dict[str, Any]] = []
        for identifier in identifiers:
            info: dict[str, Any] = dict(self._found.get(identifier) or {})
            info["zaehlpunktnummer"] = identifier
            if _is_facility(identifier):
                info["anlagenummer"] = identifier
            info.update(self._device_details_for(identifier))
            info["geschaeftspartner"] = GRID_OPERATOR
            info["gpnr"] = self.gpnr
            info["device_model"] = (
                GAS_DEVICE_MODEL if _has_no_load_profile(identifier) else DEVICE_MODEL
            )
            metering_points.append(info)

        return [{"zaehlpunkte": metering_points}]

    # ------------------------------------------------------------- readings

    def _profile_records(
        self, identifier: str, ab: str, bis: str, cache: bool = True
    ) -> list[dict[str, Any]]:
        """Return the records of the measured total of a period, cached for the day.

        ``profile_eg`` is read first; ``profile`` only when ``profile_eg`` has no rows
        for a day of the period that is over, and then the quarter hours without a
        ``profile_eg`` row take its values (_measured). A history read (``cache``
        False) is neither cached - the first statistics import reads its history a
        few months at a time, and each period only once - nor warned about when
        empty: a period before the meter delivered values has none.
        """
        cache_key = (identifier, ab, bis)
        cached = self._profiles.get(cache_key)
        if cached is not None and cached[0] == _today():
            return cached[1]

        body = self._body(identifier, ab, bis)
        community = _records(self._post(PROFILE_URLS["profile_eg"], body))
        standard = (
            _records(self._post(PROFILE_URLS["profile"], body))
            if _lacks_days(community, ab, bis)
            else []
        )
        records = _measured(community, standard)
        if not cache:
            if not records:
                LOGGER.debug(
                    "Salzburg Netz: no load profile of %s for %s to %s",
                    identifier, ab, bis,
                )
            return records
        if not records:
            LOGGER.warning(
                "Salzburg Netz: the load profile of %s for %s to %s held no record "
                "this adapter recognised. The JSON shape of the API is not "
                "documented, so please report the raw response.",
                identifier,
                ab,
                bis,
            )
        self._profiles[cache_key] = (_today(), records)
        return records

    def _billed_energy(self, identifier: str) -> list[dict[str, Any]]:
        """Return the billing periods of a gas metering point, read once a day.

        One request answers all metering points of the customer number. The billed
        energy is a bonus: when it cannot be read, the meter readings stay.
        """
        try:
            if self._consumption_rows is None or self._consumption_rows[0] != _today():
                self._consumption_rows = (
                    _today(),
                    _records(self._post(CONSUMPTION_URL, self._body())),
                )
        except SmartmeterLoginError:
            raise
        except SmartmeterError as err:
            LOGGER.warning(
                "Salzburg Netz: the billed energy of %s could not be read: %s",
                identifier, err,
            )
            return []
        records = self._consumption_rows[1]
        periods = _billed_periods(records, identifier)
        if not periods:
            LOGGER.debug(
                "Salzburg Netz: no billed energy of %s among %s row(s) with the fields %s",
                identifier,
                len(records),
                sorted({str(key) for record in records for key in record}),
            )
        return periods

    def _meter_readings(self, identifier: str) -> list[dict[str, Any]]:
        """Return the meter readings of a gas metering point, read once a day.

        One request answers all metering points of the customer number.
        """
        if self._meter_reading_rows is None or self._meter_reading_rows[0] != _today():
            self._meter_reading_rows = (
                _today(),
                _records(self._post(READINGS_URL, self._body())),
            )
        records = self._meter_reading_rows[1]
        name = (self._found.get(identifier) or {}).get("zaehlpunktName") or "Smart Meter"
        readings = _gas_readings(records, identifier)
        if periods := self._billed_energy(identifier):
            readings = _with_billed_energy(readings, periods, identifier, name)
        elif not readings:
            # Field names only: the values are personal data.
            LOGGER.warning(
                "Salzburg Netz: no usable meter reading of %s among %s row(s) with "
                "the fields %s",
                identifier,
                len(records),
                sorted({str(key) for record in records for key in record}),
            )
        return readings

    def historical_data(
        self, zaehlpunktnummer: str, date_from: date | None = None,
        date_until: date | None = None
    ) -> list[dict[str, Any]]:
        """Return the 15-minute load profile of one metering point.

        A gas metering point has none; its meter readings are returned instead,
        whatever the period.

        The default period is the last ``reread_days`` days up to today: the
        operator publishes a day between 10:00 and 12:00 and can replace its
        values later, today is still filling up, and the most recent value is the
        one the sensors show.

        The period is read at most once per day, as the operator asks. An explicit
        period is a history read of the statistics import (statistics.py): it is not
        cached, and it starts no earlier than the API accepts. No period ends after
        the API's date (_api_today), and one that starts after it is not requested.
        """
        self._ensure_session()
        identifier = str(zaehlpunktnummer or "").strip()
        if not identifier:
            raise SmartmeterQueryError("No metering point given.")
        if _has_no_load_profile(identifier):
            return self._meter_readings(identifier)

        today = _today()
        history = date_from is not None or date_until is not None
        if history and isinstance(date_from, date):
            date_from = max(date_from, _history_start(today))
        ab = _iso_date(date_from) or _iso_date(today - timedelta(days=self.reread_days))
        bis = _iso_date(date_until) or _iso_date(today)
        if ab and bis and ab > bis:
            ab, bis = bis, ab
        latest = _api_today().isoformat()
        bis = min(bis or latest, latest)

        records = (
            []
            if ab and ab > bis
            else self._profile_records(identifier, ab or "", bis, cache=not history)
        )
        name = (self._found.get(identifier) or {}).get("zaehlpunktName") or "Smart Meter"
        return _readings_from_profile(
            records, identifier, name,
            _import_start(today, self.history, self.reread_days),
        )

    def consumptions(self) -> list[dict[str, Any]]:
        """A load profile has no ready made statistics.

        The billed amounts live in the ``consumption`` category, which this
        adapter does not read yet.
        """
        return []
