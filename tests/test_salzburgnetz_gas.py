"""Tests of Salzburg Netz gas metering points: meter readings and billed energy instead of a load profile."""
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from homeassistant.components.recorder import Recorder
from homeassistant.components.recorder.statistics import statistics_during_period
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant
from pytest_homeassistant_custom_component.common import MockConfigEntry
from pytest_homeassistant_custom_component.components.recorder.common import async_wait_recording_done

from custom_components.asm.api import client_salzburgnetz as module
from custom_components.asm.api.client_salzburgnetz import SalzburgNetzClient
from custom_components.asm.api.errors import SmartmeterConnectionError
from custom_components.asm.const import DOMAIN
from custom_components.asm.statistics import StatisticsImporter

GAS = "AT9000000000000000000000000000004"
OLD = "AT9000000000000000000000000000009"
STATISTIC = "asm:at9000000000000000000000000000004_gas_energy"


def _row(point: str, day: str, value: str, meter: str = "1234", unit: str = "M3") -> dict:
    """Return a row of a /readings answer."""
    return {
        "Sparte": "Gas", "Vertrag": "1", "Anlage": "0030000001", "Zählpunkt": point,
        "Gerätenummer": meter, "Geräteart": "Zähler", "OBIS-Kennziffer": "",
        "Ablesedatum": day, "Zählerstand": value, "Maßeinheit": unit,
        "Ableseart": "Ablesung durch Netzbetreiber", "Ablesegrund": "Turnusablesung",
    }


def _bill(point: str, start: str, end: str, kwh: str, kind: str = "Gesamtverbrauch Gas") -> dict:
    """Return a row of a /consumption answer, in the shape the live API answers with."""
    return {"Zählpunkt": point, "Datum_von": start, "Datum_bis": end, "Art_der_Energiedaten": kind,
            "Wert": f"{kwh},0000000", "Einheit": "kWh"}


READINGS = {"Vertraege": [
    _row(GAS, "01.10.2026", "02100,750"),
    _row(GAS, "01.10.2024", "01000,000"),
    _row(GAS, "20251001", "1500.250", unit="m³"),
    _row("AT0040000000000000000000000000001", "01.10.2026", "100", unit="kWh"),
]}
CONSUMPTION = {"PartnerNr": "0010000000", "Zaehlpunkte": [
    _bill(GAS, "02.10.2025", "01.10.2026", "6400"),
    _bill(GAS, "02.10.2024", "01.10.2025", "5300"),
    _bill(GAS, "01.10.2023", "01.10.2024", "4000"),
    _bill(GAS, "02.10.2024", "01.10.2025", "5300"),
    _bill(OLD, "01.06.2021", "21.09.2021", "557"),
    _bill(OLD, "22.09.2021", "02.05.2022", "1281"),
    _bill(GAS, "01.10.2022", "30.09.2023", "99", kind="Etwas anderes"),
]}
ANLAGE = {"Vertraege": [{"Zählpunkt": GAS, "Sparte": "Gas", "Anlage_ist_aktiv": "X",
                         "Vertragsbeginn": "20130605", "Vertragsende": "99991231"}]}


def _answer(url: str, body: dict):
    """Answer like the API, which refuses a gas metering point as ZP."""
    if url == module.ANLAGE_URL:
        return ANLAGE
    if url == module.EQUIPMENT_URL:
        return []
    assert url in (module.READINGS_URL, module.CONSUMPTION_URL), url
    assert "ZP" not in body
    return READINGS if url == module.READINGS_URL else CONSUMPTION


def test_a_gas_metering_point_is_read_from_the_meter_readings_and_bills() -> None:
    """No load profile is asked for, and both categories are read once a day."""
    client = SalzburgNetzClient("key", "10000000", GAS)
    client._post = MagicMock(side_effect=_answer)
    reading, billed = client.historical_data(GAS)
    client.historical_data(GAS)

    assert [entry["messwert"] for entry in reading["messwerte"]] == [1000.0, 1500.250, 2100.75]
    assert reading["messwerte"][-1]["consumption_since_previous_m3"] == 600.5
    assert "statistic_id" not in reading
    assert reading["wertetyp"] == "METER_READ"  # a cumulative reading, as for Wiener Netze
    # The newest bill, as attributes of the meter reading; those of the old contract are left out.
    assert (reading["billed_energy_kwh"], reading["billed_from"], reading["billed_until"]) == (
        6400.0, "2025-10-02", "2026-10-01")
    assert reading["billed_kwh_per_day"] == round(6400 / 365, 2)
    assert reading["kwh_per_m3"] == round(6400 / 600.5, 3)
    assert billed["statistic_id"] == STATISTIC
    assert "obisCode" not in billed
    assert [(item["until"], item["kwh"]) for item in billed["billed_periods"]] == [
        ("2024-10-01", 4000.0), ("2025-10-01", 5300.0), ("2026-10-01", 6400.0)]
    urls = [call.args[0] for call in client._post.call_args_list]
    assert urls.count(module.READINGS_URL) == 1
    assert urls.count(module.CONSUMPTION_URL) == 1


def test_the_meter_readings_stay_when_the_billed_energy_cannot_be_read(caplog) -> None:
    """A refused /consumption leaves the gas sensor as it is."""
    def post(url: str, body: dict):
        if url == module.CONSUMPTION_URL:
            raise SmartmeterConnectionError("HTTP 429")
        return _answer(url, body)

    client = SalzburgNetzClient("key", "10000000", GAS)
    client._post = MagicMock(side_effect=post)
    [reading] = client.historical_data(GAS)
    assert reading["messwerte"][-1]["messwert"] == 2100.75
    assert "billed_energy_kwh" not in reading
    assert "could not be read" in caplog.text


def test_a_gas_metering_point_without_readings_has_none(caplog) -> None:
    """The warning names the fields of the answer, not its values."""
    client = SalzburgNetzClient("key", "10000000", GAS)
    client._post = MagicMock(side_effect=lambda url, body: ANLAGE if url == module.ANLAGE_URL else
                             {"Vertraege": [_row("AT9000000000000000000000000000005", "01.10.2026", "7777")]})
    assert client.historical_data(GAS) == []
    assert "Zählerstand" in caplog.text
    assert "7777" not in caplog.text


def test_a_replaced_meter_has_no_consumption_since_the_previous_reading() -> None:
    """The reading of a new meter is lower and carries another meter number."""
    rows = [_row(GAS, "01.10.2025", "1500,25"), _row(GAS, "01.03.2026", "1700"),
            _row(GAS, "01.03.2026", "1", meter="5678"), _row(GAS, "01.10.2026", "101", meter="5678")]
    [reading] = module._gas_readings(rows, GAS)
    assert [entry["messwert"] for entry in reading["messwerte"]] == [1500.25, 1700.0, 1.0, 101.0]
    assert reading["messwerte"][-1]["consumption_since_previous_m3"] == 100.0
    assert "consumption_since_previous_m3" not in reading["messwerte"][-2]


async def test_the_sensor_of_a_gas_meter(hass: HomeAssistant, monkeypatch) -> None:
    """The entry gets a gas sensor in m³ with the newest bill as attributes."""
    monkeypatch.setattr(SalzburgNetzClient, "_post", lambda self, url, body: _answer(url, body))
    entry = MockConfigEntry(
        domain=DOMAIN, title="Salzburg Netz (10000000)", unique_id="salzburgnetz_10000000",
        data={"provider": "salzburgnetz", "api_key": "key", "gpnr": "10000000", "metering_points": GAS},
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.LOADED

    [state] = [s for s in hass.states.async_all("sensor") if s.attributes.get("device_class") == "gas"]
    assert state.state == "2100.75"
    assert state.attributes["unit_of_measurement"] == "m³"
    # The Energy dashboard takes the billed energy statistic, so the entity compiles none.
    assert "state_class" not in state.attributes
    assert state.attributes["latest_consumption_since_previous_m3"] == 600.5
    assert state.attributes["billed_energy_kwh"] == 6400.0
    assert state.attributes["kwh_per_m3"] == round(6400 / 600.5, 3)


@pytest.fixture
async def mock_recorder_before_hass(async_setup_recorder_instance) -> None:
    """Set up the recorder before Home Assistant, for recorder_mock."""


async def _stored(hass: HomeAssistant, recorder: Recorder) -> list[tuple[float, float]]:
    """Return (state, sum) of every stored row of the billed energy statistic."""
    await async_wait_recording_done(hass)
    found = await recorder.async_add_executor_job(
        statistics_during_period, hass, datetime(2000, 1, 1, tzinfo=UTC), None,
        {STATISTIC}, "hour", None, {"state", "sum"},
    )
    return [(row["state"], row["sum"]) for row in found[STATISTIC]]


async def test_the_billed_energy_is_imported_at_the_end_of_each_period(recorder_mock: Recorder, hass: HomeAssistant) -> None:
    """Importing again changes nothing; a new bill is added and a corrected one replaces its old value."""
    importer = StatisticsImporter(hass, MagicMock())

    async def poll(*rows: dict) -> None:
        periods = module._billed_periods(list(rows), GAS)
        reading = module._with_billed_energy([], periods, GAS, "Smart Meter")
        await importer.async_import({GAS: {"readings": reading}})

    first, second, third = (
        _bill(GAS, "01.10.2023", "01.10.2024", "4000"), _bill(GAS, "02.10.2024", "01.10.2025", "5300"),
        _bill(GAS, "02.10.2025", "01.10.2026", "6400"),
    )
    expected = [(4000.0, 4000.0), (9300.0, 9300.0), (15700.0, 15700.0)]
    await poll(first, second, third)
    assert await _stored(hass, recorder_mock) == expected
    await poll(first, second, third)
    assert await _stored(hass, recorder_mock) == expected

    # The oldest bill is no longer listed, a new one arrives, and one was billed again.
    await poll(_bill(GAS, "02.10.2024", "01.10.2025", "5400"), third, _bill(GAS, "02.10.2026", "01.10.2027", "7000"))
    assert await _stored(hass, recorder_mock) == [
        (4000.0, 4000.0), (9400.0, 9400.0), (15800.0, 15800.0), (22800.0, 22800.0)]


async def test_a_poll_imports_the_billed_energy(recorder_mock: Recorder, hass: HomeAssistant, monkeypatch) -> None:
    """The entry's first poll starts the import by itself."""
    monkeypatch.setattr(SalzburgNetzClient, "_post", lambda self, url, body: _answer(url, body))
    entry = MockConfigEntry(
        domain=DOMAIN, title="Salzburg Netz (10000000)", unique_id="salzburgnetz_10000000",
        data={"provider": "salzburgnetz", "api_key": "key", "gpnr": "10000000", "metering_points": GAS},
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert await _stored(hass, recorder_mock) == [(4000.0, 4000.0), (9300.0, 9300.0), (15700.0, 15700.0)]
