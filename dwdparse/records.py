"""Types of the records that the parsers yield.

The records are plain dicts at runtime. These TypedDicts only tell type
checkers which keys a record has and which types their values have.
"""
import datetime
from typing import NotRequired, TypedDict


class MOSMIXRecord(TypedDict):
    observation_type: str
    source: str
    lat: float
    lon: float
    height: float
    dwd_station_id: str | None
    wmo_station_id: str | None
    station_name: str | None
    timestamp: datetime.datetime
    # Each element is present if the file has it
    cloud_cover: NotRequired[float | None]
    condition: NotRequired[str | None]
    dew_point: NotRequired[float | None]
    precipitation: NotRequired[float | None]
    precipitation_probability: NotRequired[float | None]
    precipitation_probability_6h: NotRequired[float | None]
    pressure_msl: NotRequired[float | None]
    solar: NotRequired[float | None]
    sunshine: NotRequired[float | None]
    temperature: NotRequired[float | None]
    visibility: NotRequired[float | None]
    wind_direction: NotRequired[float | None]
    wind_gust_speed: NotRequired[float | None]
    wind_speed: NotRequired[float | None]


class SYNOPRecord(TypedDict):
    observation_type: str
    lat: float
    lon: float
    height: float
    dwd_station_id: str | None
    wmo_station_id: str
    station_name: str
    timestamp: datetime.datetime
    # Each element is present if the message has it
    cloud_cover: NotRequired[float | None]
    condition: NotRequired[str | None]
    dew_point: NotRequired[float | None]
    pressure_msl: NotRequired[float | None]
    relative_humidity: NotRequired[float | None]
    temperature: NotRequired[float | None]
    visibility: NotRequired[float | None]
    # The suffix is the period in minutes
    precipitation_10: NotRequired[float | None]
    precipitation_30: NotRequired[float | None]
    precipitation_60: NotRequired[float | None]
    solar_10: NotRequired[float | None]
    solar_30: NotRequired[float | None]
    solar_60: NotRequired[float | None]
    sunshine_10: NotRequired[float | None]
    sunshine_30: NotRequired[float | None]
    sunshine_60: NotRequired[float | None]
    wind_direction_10: NotRequired[float | None]
    wind_direction_30: NotRequired[float | None]
    wind_direction_60: NotRequired[float | None]
    wind_gust_direction_10: NotRequired[float | None]
    wind_gust_direction_30: NotRequired[float | None]
    wind_gust_direction_60: NotRequired[float | None]
    wind_gust_speed_10: NotRequired[float | None]
    wind_gust_speed_30: NotRequired[float | None]
    wind_gust_speed_60: NotRequired[float | None]
    wind_speed_10: NotRequired[float | None]
    wind_speed_30: NotRequired[float | None]
    wind_speed_60: NotRequired[float | None]


class CurrentObservationsRecord(TypedDict):
    observation_type: str
    # lat, lon, height and station_name are what the caller passed in
    lat: float | None
    lon: float | None
    height: float | None
    dwd_station_id: str | None
    wmo_station_id: str
    station_name: str | None
    timestamp: datetime.datetime
    cloud_cover: float | None
    condition: str | None
    dew_point: float | None
    precipitation: float | None
    pressure_msl: float | None
    relative_humidity: float | None
    solar: float | None
    sunshine: float | None
    temperature: float | None
    visibility: float | None
    wind_direction: float | None
    wind_gust_speed: float | None
    wind_speed: float | None


class ObservationsRecord(TypedDict):
    """The keys that all hourly and 10-minute observation records have."""
    observation_type: str
    source: str
    lat: float
    lon: float
    height: float
    dwd_station_id: str
    wmo_station_id: str | None
    station_name: str
    timestamp: datetime.datetime


class CloudCoverObservationsRecord(ObservationsRecord):
    cloud_cover: int | None


class DewPointObservationsRecord(ObservationsRecord):
    dew_point: float | None


class TemperatureObservationsRecord(ObservationsRecord):
    relative_humidity: float | None
    temperature: float | None


class PrecipitationObservationsRecord(ObservationsRecord):
    precipitation: float | None
    condition: str | None


class VisibilityObservationsRecord(ObservationsRecord):
    visibility: int | None


class WindObservationsRecord(ObservationsRecord):
    wind_direction: int | None
    wind_speed: float | None


class WindGustsObservationsRecord(ObservationsRecord):
    wind_gust_direction: float | None
    wind_gust_speed: float | None


class SunshineObservationsRecord(ObservationsRecord):
    sunshine: int | None


class PressureObservationsRecord(ObservationsRecord):
    pressure_msl: int | None


class SolarRadiationObservationsRecord(ObservationsRecord):
    solar: float | None


class RadarRecord(TypedDict):
    observation_type: str
    source: str
    timestamp: datetime.datetime
    # A grid of rows, None where there is no data
    precipitation_5: list[list[float | None]]


class CAPRecord(TypedDict):
    id: str
    status: NotRequired[str]
    # Present if the alert has German info
    event_de: NotRequired[str | None]
    headline_de: NotRequired[str | None]
    description_de: NotRequired[str | None]
    instruction_de: NotRequired[str | None]
    event_en: str | None
    headline_en: str | None
    description_en: str | None
    instruction_en: str | None
    event_code: int | None
    warn_cell_ids: list[int]
    category: str | None
    response_type: str | None
    urgency: str | None
    severity: str | None
    certainty: str | None
    effective: datetime.datetime | None
    onset: datetime.datetime | None
    expires: datetime.datetime | None
