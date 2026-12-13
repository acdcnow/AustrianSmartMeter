"""Sensor platform for Austria Smartmeter."""
from __future__ import annotations

from datetime import datetime
from typing import Any

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorStateClass,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    EntityCategory,
    UnitOfEnergy,
    UnitOfPower,
    UnitOfVolume,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.util import dt as dt_util

from .const import (
    DOMAIN,
    OBIS_NAMES,
    PROVIDER_AWATTAR,
    PROVIDER_SALZBURGNETZ,
    PROVIDER_SELECTRA,
    PROVIDER_DSMR,
    PROVIDER_ENERGIEDATEN,
    PROVIDER_ENERGYLIVE,
    PROVIDER_EWERK_GOESTING,
    PROVIDER_NETZ_NOE,
    PROVIDER_STADTWERKE_AMSTETTEN,
    PROVIDER_WIENER_NETZE,
)
from .coordinator import AustriaSmartMeterCoordinator

# Readings that describe the consumption of a period (and therefore reset every
# day) instead of a cumulative meter reading.
_PERIOD_VALUE_TYPES = {"DAY", "CONSUMPTION", "QUARTER_HOUR"}

# Only devices with this state class may carry a `last_reset` attribute.
_PERIOD_STATE_CLASS = SensorStateClass.TOTAL

# Keys of the latest entry of a reading that are not repeated as latest_<key>
# attributes.
_LATEST_SKIPPED = frozenset(
    {"messwert", "value", "amount", "qualitaet", "status", "validated"}
)
# The entries of a reading that carries a statistic_id are the totals of whole
# days; whether the latest day is validated (complete and measured) is kept.
_LATEST_SKIPPED_STATISTIC = _LATEST_SKIPPED - {"validated"}

# The consumption registers, whose statistic the "Latest Data" entity names.
_CONSUMPTION_OBIS = ("1-1:1.9.0", "1-1:1.8.0")

# Instantaneous power. Power is a measurement, not a counter, whatever the
# provider's value type says.
_POWER_UNIT = "W"

_PROVIDER_PORTALS = {
    PROVIDER_WIENER_NETZE: ("Wiener Netze", "https://smartmeter-web.wienernetze.at/"),
    PROVIDER_NETZ_NOE: ("Netz Niederösterreich (EVN)", "https://smartmeter.netz-noe.at/"),
    PROVIDER_ENERGYLIVE: ("smartENERGY", "https://www.smartenergy.at/energylive"),
    PROVIDER_ENERGIEDATEN: ("energiedaten.at", "https://energiedaten.at/"),
    PROVIDER_DSMR: ("DSMR / P1 meter", None),
    PROVIDER_AWATTAR: ("aWATTar", "https://www.awattar.at/services/api"),
    PROVIDER_SELECTRA: ("Selectra", "https://selectra.at/api-planung"),
    PROVIDER_SALZBURGNETZ: (
        "Salzburg Netz",
        "https://www.salzburgnetz.at/service/serviceportal/"
        "programmierschnittstelle.html",
    ),
    PROVIDER_EWERK_GOESTING: (
        "E-Werk Gösting",
        "https://goesting-dav.mein-portal.at/bkp/login",
    ),
    PROVIDER_STADTWERKE_AMSTETTEN: (
        "Stadtwerke Amstetten",
        "https://amstetten-dav.mein-portal.at/bkp/login",
    ),
}


def _as_float(value: Any) -> float | None:
    """Return ``value`` as a float, or None when it is not a number."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _provider_details(provider_id: str | None) -> tuple[str, str | None]:
    """Return the manufacturer and portal URL for a provider."""
    return _PROVIDER_PORTALS.get(
        provider_id or "", ("Austria Smartmeter Integration", None)
    )


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up Austria Smartmeter sensors.

    A later poll can bring readings that the first one lacked, for instance when
    the first read was refused; their entities are added then.
    """
    coordinator: AustriaSmartMeterCoordinator = entry.runtime_data
    added: set[str | None] = set()

    @callback
    def _async_add_new_entities() -> None:
        entities = [
            entity for entity in _entities(coordinator) if entity.unique_id not in added
        ]
        added.update(entity.unique_id for entity in entities)
        if entities:
            async_add_entities(entities)

    _async_add_new_entities()
    entry.async_on_unload(coordinator.async_add_listener(_async_add_new_entities))


def _entities(coordinator: AustriaSmartMeterCoordinator) -> list[SensorEntity]:
    """Return the entities of the coordinator's data."""
    entities: list[SensorEntity] = []

    # Iterate over all Zählpunkte found in the data
    for zp_num, zp_data in coordinator.data.items():
        readings = zp_data.get("readings", [])
        stats = zp_data.get("stats", {})
        info = zp_data.get("info", {})

        # 1. Main OBIS Sensors (Zählerstände)
        if isinstance(readings, dict):
            readings = [readings]
        for reading_data in readings:
            if isinstance(reading_data, dict) and "obisCode" in reading_data:
                entities.append(
                    AustriaSmartMeterSensor(coordinator, zp_num, reading_data, info)
                )

        # 1b. How far the data reaches, for readings that say so (data_until):
        # one timestamp per metering point.
        if any(isinstance(reading, dict) and "data_until" in reading for reading in readings):
            entities.append(AustriaSmartMeterDataUntil(coordinator, zp_num, info))

        # 2. Diagnostic Sensors (Static Info & Address)
        if "zaehlpunktnummer" in info:
            entities.append(AustriaSmartMeterDiagnostic(
                coordinator, zp_num, "zaehlpunktnummer", "Metering Point ID", info["zaehlpunktnummer"]
            ))
        if "geschaeftspartner" in info:
            entities.append(AustriaSmartMeterDiagnostic(
                coordinator, zp_num, "customer_id", "Customer ID", info["geschaeftspartner"]
            ))
        if "isSmartMeterMarketReady" in info:
            entities.append(AustriaSmartMeterDiagnostic(
                coordinator, zp_num, "market_ready", "Market Ready", info["isSmartMeterMarketReady"]
            ))
        if "isActive" in info:
            entities.append(AustriaSmartMeterDiagnostic(
                coordinator, zp_num, "is_active", "Contract Active", info["isActive"]
            ))
        if "smartMeterType" in info and info["smartMeterType"]:
            entities.append(AustriaSmartMeterDiagnostic(
                coordinator, zp_num, "smart_meter_type", "Smart Meter Type", info["smartMeterType"]
            ))
        if "showConsumption" in info:
            entities.append(AustriaSmartMeterDiagnostic(
                coordinator, zp_num, "show_consumption", "Consumption Visible", info["showConsumption"]
            ))

        if "anlage" in info and isinstance(info["anlage"], dict) and "typ" in info["anlage"]:
            entities.append(AustriaSmartMeterDiagnostic(
                coordinator, zp_num, "facility_type", "Facility Type", info["anlage"]["typ"]
            ))

        if "verbrauchsstelle" in info and isinstance(info["verbrauchsstelle"], dict):
            addr = info["verbrauchsstelle"]

            full_addr = (
                f"{addr.get('strasse', '')} {addr.get('hausnummer', '')}, "
                f"{addr.get('postleitzahl', '')} {addr.get('ort', '')}"
            )
            entities.append(AustriaSmartMeterDiagnostic(
                coordinator, zp_num, "address", "Address", full_addr.strip()
            ))

            addr_fields = {
                "strasse": "Street",
                "hausnummer": "Street Number",
                "stiege": "Stair",
                "tuer": "Door",
                "postleitzahl": "Postal Code",
                "ort": "City",
                "laengengrad": "Longitude",
                "breitengrad": "Latitude",
            }
            for key, label in addr_fields.items():
                if addr.get(key):
                    entities.append(AustriaSmartMeterDiagnostic(
                        coordinator, zp_num, f"address_{key}", f"Address {label}", addr[key]
                    ))

        # 3. Statistic Sensors (Consumption Yesterday, etc.)
        statistic_fields = {
            "consumptionYesterday": "Consumption Yesterday",
            "consumptionDayBeforeYesterday": "Consumption Day Before Yesterday",
        }
        for key, label in statistic_fields.items():
            if key in stats:
                entities.append(AustriaSmartMeterStatistic(
                    coordinator, zp_num, stats[key], label, key
                ))

    return entities


def _get_clean_meter_name(info: dict[str, Any]) -> str:
    """Return a clean meter name without the AT... number."""
    return info.get("zaehlpunktName") or "Smart Meter"


def _get_shared_device_info(
    zaehlpunkt: str, info: dict[str, Any], provider_id: str | None = None
) -> DeviceInfo:
    """Generate the device info dict shared by all entities of a meter."""
    manufacturer, configuration_url = _provider_details(provider_id)

    # A provider that is not a meter (a price feed, a P1 interface) may name its
    # own model; the generic default stays "Smart Meter …".
    model = info.get("device_model") or f"Smart Meter {info.get('zaehlpunktAnlagentyp', '')}"

    return DeviceInfo(
        identifiers={(DOMAIN, zaehlpunkt)},
        name=_get_clean_meter_name(info),
        manufacturer=manufacturer,
        model=model.strip(),
        serial_number=info.get("geraetNumber"),
        hw_version=str(info.get("equipmentNumber") or "Unknown"),
        configuration_url=configuration_url,
    )


class AustriaSmartMeterSensor(CoordinatorEntity[AustriaSmartMeterCoordinator], SensorEntity):
    """Main Sensor (OBIS readings)."""

    def __init__(self, coordinator, zaehlpunkt, obis_data, info) -> None:
        super().__init__(coordinator)
        self._zaehlpunkt = zaehlpunkt
        self._obis_code = obis_data.get("obisCode")

        # Unit handling
        self._unit = obis_data.get("einheit")

        # Init defaults
        self._attr_native_unit_of_measurement = None
        self._attr_device_class = None
        self._attr_state_class = None

        readable_obis = (
            obis_data.get("name") or OBIS_NAMES.get(self._obis_code, self._obis_code)
        )

        # Check if this is a known Energy Meter OBIS code
        is_known_energy_obis = self._obis_code in OBIS_NAMES

        if self._unit == _POWER_UNIT:
            # Instantaneous power (W), read live from a meter. It is a
            # measurement, so it must never be folded into energy statistics.
            self._attr_device_class = SensorDeviceClass.POWER
            self._attr_state_class = SensorStateClass.MEASUREMENT
            self._attr_native_unit_of_measurement = UnitOfPower.WATT
        elif self._unit == UnitOfVolume.CUBIC_METERS:
            # A gas meter reading, read about once a year. It has no state class: the
            # Energy dashboard takes the billed energy statistic instead.
            self._attr_device_class = SensorDeviceClass.GAS
            self._attr_native_unit_of_measurement = UnitOfVolume.CUBIC_METERS
        elif is_known_energy_obis or self._unit in ["kWh", "Wh"]:
            # FORCE Energy Configuration with Wh
            self._attr_device_class = SensorDeviceClass.ENERGY
            self._attr_state_class = _state_class_for(obis_data)

            # The portal values are normalised to Wh by the API clients.
            self._attr_native_unit_of_measurement = UnitOfEnergy.WATT_HOUR
        elif self._unit:
            # A unit the platform does not model, for instance the ct/kWh of a
            # price feed. The value is still a measurement - it can be charted -
            # it simply has no device class.
            self._attr_native_unit_of_measurement = self._unit
            self._attr_state_class = SensorStateClass.MEASUREMENT

        if obis_data.get("statistic_id"):
            # The provider's values reach the long-term statistics under this
            # statistic_id, with their real timestamps (statistics.py).
            # Statistics compiled from the entity's state would record them at
            # poll time, so the entity has no state class.
            self._attr_state_class = None

        # Naming
        meter_name = _get_clean_meter_name(info)
        self._attr_name = f"{meter_name} {readable_obis}"
        self._attr_unique_id = f"{zaehlpunkt}_{self._obis_code}"
        self._attr_device_info = _get_shared_device_info(
            zaehlpunkt, info, coordinator.provider
        )

    def _get_current_obis_data(self) -> dict | None:
        """Return the reading block of this sensor's OBIS code."""
        all_readings = self.coordinator.data.get(self._zaehlpunkt, {}).get("readings", [])
        if isinstance(all_readings, dict):
            all_readings = [all_readings]
        for reading in all_readings:
            if isinstance(reading, dict) and reading.get("obisCode") == self._obis_code:
                return reading
        return None

    def _get_latest_reading(self, values: list) -> dict | None:
        """Return the most recent entry of a reading list."""
        valid_values = []
        for value in values or []:
            if not isinstance(value, dict):
                continue
            timestamp = (
                value.get("zeitBis")
                or value.get("zeitVon")
                or value.get("zeitpunkt")
                or value.get("date")
                or value.get("timestamp")
                or value.get("readAt")
            )
            if timestamp:
                valid_values.append((timestamp, value))
        if not valid_values:
            return None
        return sorted(valid_values, key=lambda item: item[0])[-1][1]

    @property
    def native_value(self) -> float | None:
        """Return the latest value of this OBIS code."""
        data = self._get_current_obis_data()
        if not data:
            return None
        latest = self._get_latest_reading(data.get("messwerte"))
        if not latest:
            return None
        for key in ("messwert", "value", "amount"):
            if (result := _as_float(latest.get(key))) is not None:
                return result
        return None

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        """Return the attributes for the main sensor."""
        data = self._get_current_obis_data() or {}
        attributes: dict[str, Any] = {
            "zaehlpunkt": self._zaehlpunkt,
            "obis_code": self._obis_code,
            "raw_unit": data.get("einheit") or "Wh (assumed)",
        }
        statistic_id = data.get("statistic_id")
        if statistic_id:
            attributes["statistic_id"] = statistic_id
            if data.get("history_start"):
                attributes["history_start"] = data["history_start"]
        # How far the values reach, and those held back until they are final.
        for key in (
            "data_until", "held_back", "settles_at", "billed_energy_kwh", "billed_from",
            "billed_until", "billed_kwh_per_day", "kwh_per_m3",
        ):
            if key in data:
                attributes[key] = data[key]

        info = self.coordinator.data.get(self._zaehlpunkt, {}).get("info", {})
        for key, value in info.items():
            if isinstance(value, list):
                continue
            if isinstance(value, dict):
                for sub_key, sub_value in value.items():
                    if isinstance(sub_value, (str, int, float, bool)) or sub_value is None:
                        attributes[f"{key}_{sub_key}"] = sub_value
            else:
                attributes[key] = value

        latest = self._get_latest_reading(data.get("messwerte"))
        if latest:
            attributes["last_reading_date"] = (
                latest.get("zeitBis")
                or latest.get("zeitVon")
                or latest.get("zeitpunkt")
                or latest.get("date")
            )
            attributes["validation_status"] = latest.get("qualitaet") or latest.get("status")

            skipped = _LATEST_SKIPPED_STATISTIC if statistic_id else _LATEST_SKIPPED
            for key, value in latest.items():
                if key not in skipped:
                    attributes[f"latest_{key}"] = value
        return attributes


class AustriaSmartMeterDiagnostic(
    CoordinatorEntity[AustriaSmartMeterCoordinator], SensorEntity
):
    """Diagnostic Sensor for static info."""

    def __init__(self, coordinator, zaehlpunkt, key, name_suffix, value) -> None:
        super().__init__(coordinator)
        self._zaehlpunkt = zaehlpunkt

        info = coordinator.data.get(zaehlpunkt, {}).get("info", {})
        meter_name = _get_clean_meter_name(info)

        self._attr_name = f"{meter_name} {name_suffix}"
        self._attr_unique_id = f"{zaehlpunkt}_diag_{key}"
        self._attr_entity_category = EntityCategory.DIAGNOSTIC
        self._attr_native_value = str(value)
        self._attr_icon = "mdi:information-outline"
        self._attr_device_info = _get_shared_device_info(
            zaehlpunkt, info, coordinator.provider
        )


class AustriaSmartMeterDataUntil(
    CoordinatorEntity[AustriaSmartMeterCoordinator], SensorEntity
):
    """Diagnostic timestamp: how far the data of a metering point reaches.

    For readings that name the end of their newest value (``data_until``), such as
    a portal that publishes a day only on the next day. The state follows every
    poll: the newest ``data_until`` of the metering point's readings.
    """

    _attr_device_class = SensorDeviceClass.TIMESTAMP
    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_icon = "mdi:clock-check-outline"

    def __init__(self, coordinator, zaehlpunkt, info) -> None:
        super().__init__(coordinator)
        self._zaehlpunkt = zaehlpunkt
        self._attr_name = f"{_get_clean_meter_name(info)} Latest Data"
        self._attr_unique_id = f"{zaehlpunkt}_data_until"
        self._attr_device_info = _get_shared_device_info(
            zaehlpunkt, info, coordinator.provider
        )

    def _readings(self) -> list[dict[str, Any]]:
        """Return the current readings of the metering point."""
        readings = self.coordinator.data.get(self._zaehlpunkt, {}).get("readings", [])
        if isinstance(readings, dict):
            readings = [readings]
        return [reading for reading in readings or [] if isinstance(reading, dict)]

    @property
    def native_value(self) -> datetime | None:
        """Return the newest ``data_until``; None when none can be parsed."""
        newest: datetime | None = None
        for reading in self._readings():
            value = reading.get("data_until")
            if not isinstance(value, str):
                continue
            try:
                moment = dt_util.parse_datetime(value)
            except ValueError:  # well formed, but no valid date
                moment = None
            # A timestamp needs its offset; the newest instant wins.
            if moment is not None and moment.tzinfo is not None:
                if newest is None or moment > newest:
                    newest = moment
        return newest

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        """Return the statistic of the consumption reading, if it has one."""
        for reading in self._readings():
            if reading.get("obisCode") in _CONSUMPTION_OBIS and reading.get(
                "statistic_id"
            ):
                return {"statistic_id": reading["statistic_id"]}
        return {}


class AustriaSmartMeterStatistic(
    CoordinatorEntity[AustriaSmartMeterCoordinator], SensorEntity
):
    """Statistic Sensor for Daily Consumptions."""

    def __init__(self, coordinator, zaehlpunkt, stat_data, name_suffix, key_id) -> None:
        super().__init__(coordinator)
        self._zaehlpunkt = zaehlpunkt
        self._key_id = key_id

        info = coordinator.data.get(zaehlpunkt, {}).get("info", {})
        meter_name = _get_clean_meter_name(info)

        self._attr_name = f"{meter_name} {name_suffix}"
        self._attr_unique_id = f"{zaehlpunkt}_stat_{key_id}"
        self._attr_device_class = SensorDeviceClass.ENERGY
        # Daily values, not a cumulative meter reading. A provider that imports
        # the consumption into long-term statistics (statistic_id) records it
        # with its real timestamps; the entity then compiles no statistics.
        stats = coordinator.data.get(zaehlpunkt, {}).get("stats", {})
        self._attr_state_class = (
            None if (stats or {}).get("statistic_id") else _PERIOD_STATE_CLASS
        )
        self._attr_native_unit_of_measurement = UnitOfEnergy.WATT_HOUR
        self._attr_device_info = _get_shared_device_info(
            zaehlpunkt, info, coordinator.provider
        )

    @property
    def native_value(self) -> float | None:
        """Return the consumption of the day."""
        stats = self.coordinator.data.get(self._zaehlpunkt, {}).get("stats", {})
        data = (stats or {}).get(self._key_id)
        if not data:
            return None
        return _as_float(data.get("value"))

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        """Return the attributes of the statistic."""
        stats = self.coordinator.data.get(self._zaehlpunkt, {}).get("stats", {})
        data = (stats or {}).get(self._key_id)
        if not data:
            return {}
        attributes = {
            "date": data.get("date"),
            "validated": data.get("validated"),
        }
        if statistic_id := (stats or {}).get("statistic_id"):
            attributes["statistic_id"] = statistic_id
        return attributes


def _state_class_for(obis_data: dict[str, Any]) -> SensorStateClass:
    """Return the proper state class for a reading.

    Consumption values of a period reset every day, they must not be reported as
    total increasing meter readings.
    """
    value_type = str(obis_data.get("wertetyp") or "").upper()
    if value_type in _PERIOD_VALUE_TYPES:
        return _PERIOD_STATE_CLASS
    return SensorStateClass.TOTAL_INCREASING
