import array
import bz2
import csv
import datetime
import io
import itertools
import json
import logging
import os
import re
import sys
import tarfile
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import suppress
from typing import IO, Any, Generic, Literal, TypeVar, cast, overload

from dwdparse.records import (
    CAPRecord,
    CloudCoverObservationsRecord,
    CurrentObservationsRecord,
    DewPointObservationsRecord,
    MOSMIXRecord,
    ObservationsRecord,
    PrecipitationObservationsRecord,
    PressureObservationsRecord,
    RadarRecord,
    SolarRadiationObservationsRecord,
    SunshineObservationsRecord,
    SYNOPRecord,
    TemperatureObservationsRecord,
    VisibilityObservationsRecord,
    WindGustsObservationsRecord,
    WindObservationsRecord,
)
from dwdparse.stations import (
    dwd_id_to_wmo,
    wmo_id_to_dwd,
)
from dwdparse.units import (
    celsius_to_kelvin,
    current_observations_weather_code_to_condition,
    eighths_to_percent,
    hpa_to_pa,
    j_per_cm2_to_j_per_m2,
    kj_per_m2_to_j_per_m2,
    km_to_m,
    kmh_to_ms,
    minutes_to_seconds,
    synop_current_weather_code_to_condition,
    synop_form_of_precipitation_code_to_condition,
    synop_past_weather_code_to_condition,
    w_per_m2_to_hourly_j_per_m2,
)


# Fields `_sanitize_value` has bounds for; keep in sync with the ladder there.
_BOUNDED_FIELDS = {
    'precipitation', 'wind_speed', 'wind_direction', 'cloud_cover',
    'relative_humidity', 'sunshine',
}


_T = TypeVar('_T')
# The type of the records a parser yields
_R_co = TypeVar('_R_co', bound=Mapping[str, object], covariant=True)
_Obs_co = TypeVar('_Obs_co', bound=ObservationsRecord, covariant=True)
Record = dict[str, Any]
StrPath = str | os.PathLike[str]
LatLonHistory = dict[datetime.datetime, tuple[float, float, float, str]]


class SkipRecord(Exception):
    pass


class Parser(Generic[_R_co]):

    @property
    def logger(self) -> logging.Logger:
        if not hasattr(self, '_logger'):
            name = __name__ + '.' + self.__class__.__name__
            self._logger = logging.getLogger(name)
        return self._logger

    def parse(self, path: StrPath, **extra: Any) -> Iterator[_R_co]:
        raise NotImplementedError

    def get_extra_urls(self, path: StrPath) -> dict[str, str]:
        return {}

    @staticmethod
    def _is_tag(element: ET.Element, tag: str, ns: dict[str, str]) -> bool:
        prefix, tag = tag.split(':')
        return element.tag == f'{{{ns[prefix]}}}{tag}'

    @staticmethod
    def _non_empty(text: str | None, tag: str) -> str:
        """Return the text of an element that must not be empty."""
        if text is None:
            raise ValueError(f"Empty {tag} element")
        return text

    @overload
    @classmethod
    def _find_text(
        cls,
        element: ET.Element,
        tag: str,
        ns: dict[str, str],
        non_empty: Literal[False] = False,
    ) -> str | None: ...

    @overload
    @classmethod
    def _find_text(
        cls,
        element: ET.Element,
        tag: str,
        ns: dict[str, str],
        non_empty: Literal[True],
    ) -> str: ...

    @classmethod
    def _find_text(
        cls,
        element: ET.Element,
        tag: str,
        ns: dict[str, str],
        non_empty: bool = False,
    ) -> str | None:
        """Return a required child's text.

        An element without text gives None, or a ValueError if non_empty.
        """
        child = element.find(tag, ns)
        if child is None:
            raise ValueError(f"Missing {tag} element")
        return cls._non_empty(child.text, tag) if non_empty else child.text

    def sanitize_record(self, record: Record) -> None:
        for field, value in record.items():
            if value is None:
                continue
            # Repeats the test in `_sanitize_value` in a cheaper form,
            # which is only worth having because this loop runs once per
            # value -- about 26 million times for one MOSMIX_S file. A
            # digit suffix means a digit at the end, so this cannot skip
            # a field `_sanitize_value` would have changed.
            if field not in _BOUNDED_FIELDS and not field[-1:].isdigit():
                continue
            fixed = self._sanitize_value(field, value)
            if fixed != value:
                self.logger.warning(
                    "Fixing out-of-bounds %s value %r -> %r in %s",
                    field, value, fixed, record)
                record[field] = fixed

    def sanitize_records(self, records: Iterable[Record]) -> Iterator[Record]:
        for record in records:
            self.sanitize_record(record)
            yield record

    @staticmethod
    def _sanitize_value(field: str, value: Any) -> Any:
        if field not in _BOUNDED_FIELDS:
            # A trailing '_<seconds>' time period (used by SYNOPParser,
            # e.g. precipitation_60) gets the same bounds as the bare
            # field.
            head, _, tail = field.rpartition('_')
            if not (tail.isdigit() and head in _BOUNDED_FIELDS):
                return value
            field = head
        if field in ('precipitation', 'wind_speed'):
            if value < 0:
                return 0
        elif field == 'wind_direction':
            if value < 0 or value > 360:
                return value % 360
        elif field in ('cloud_cover', 'relative_humidity'):
            if value < 0:
                return 0
            if value > 100:
                return 100
        elif field == 'sunshine':
            if value < 0:
                return 0
            if value > 3600:
                return 3600
        return value


class MOSMIXParser(Parser[MOSMIXRecord]):

    ELEMENTS = {
        'DD': 'wind_direction',
        'FF': 'wind_speed',
        'FX1': 'wind_gust_speed',
        'N': 'cloud_cover',
        'PPPP': 'pressure_msl',
        'R101': 'precipitation_probability',
        'R602': 'precipitation_probability_6h',
        'Rad1h': 'solar',
        'RR1c': 'precipitation',
        'SunD1': 'sunshine',
        'Td': 'dew_point',
        'TTT': 'temperature',
        'VV': 'visibility',
        'ww': 'condition',
    }

    # Takes no extras: an unexpected keyword stays a TypeError.
    def parse(  # type: ignore[override]
        self,
        path: StrPath,
    ) -> Iterator[MOSMIXRecord]:
        self.logger.info("Parsing %s", path)
        with zipfile.ZipFile(path) as zf:
            infolist = zf.infolist()
            if len(infolist) != 1:
                raise ValueError(f'Unexpected zip content in {path}')
            with zf.open(infolist[0]) as f:
                yield from cast(
                    Iterator[MOSMIXRecord], self._parse_stream(f))

    def _parse_stream(self, f: IO[bytes]) -> Iterator[Record]:
        timestamps = None
        source = None
        ns: dict[str, str] = {}
        for event, element in ET.iterparse(f, ['end', 'start-ns']):
            if event == 'start-ns':
                ns[element[0]] = element[1]
                continue
            elif self._is_tag(element, 'dwd:ProductID', ns):
                if source is not None:
                    raise ValueError("Unexpected extra product ID")
                source = element.text
            elif self._is_tag(element, 'dwd:IssueTime', ns):
                if source is None:
                    raise ValueError("Unexpected issue time w/o ID")
                source += ':' + self._non_empty(element.text, 'dwd:IssueTime')
            elif self._is_tag(element, 'dwd:ForecastTimeSteps', ns):
                if timestamps is not None:
                    raise ValueError("Unexpected extra time steps")
                timestamps = self.parse_timestamps(element, ns)
            elif self._is_tag(element, 'kml:Placemark', ns):
                if timestamps is None:
                    raise ValueError("Placemark without time steps")
                if source is None:
                    raise ValueError("Placemark without source")
                records = self.parse_station(element, ns, timestamps, source)
                yield from self.sanitize_records(records)
                # XXX: Reduce memory footprint from 1 GB to 30 MB
                element.clear()

    def parse_timestamps(
        self,
        steps: ET.Element,
        ns: dict[str, str],
    ) -> list[datetime.datetime]:
        return [
            datetime.datetime.fromisoformat(
                self._non_empty(el.text, 'dwd:TimeStep'))
            for el in steps.findall('dwd:TimeStep', ns)
        ]

    def parse_station(
        self,
        place: ET.Element,
        ns: dict[str, str],
        timestamps: list[datetime.datetime],
        source: str,
    ) -> Iterable[Record]:
        wmo_station_id = self._find_text(place, 'kml:name', ns)
        # An empty kml:name gives None, which maps to no DWD ID.
        dwd_station_id = wmo_id_to_dwd(
            wmo_station_id)  # type: ignore[arg-type]
        station_name = self._find_text(place, 'kml:description', ns)
        point = place.find('kml:Point', ns)
        coords = None if point is None else point.find('kml:coordinates', ns)
        if coords is None or coords.text is None:
            self.logger.warning(
                "Ignoring station without coordinates, WMO ID '%s', DWD ID "
                "'%s', name '%s'",
                wmo_station_id, dwd_station_id, station_name)
            return []
        lon, lat, height = coords.text.split(',')
        records: dict[str, list[Any]] = {'timestamp': timestamps}
        data = place.find('kml:ExtendedData', ns)
        if data is None:
            raise ValueError("Missing kml:ExtendedData element")
        for forecast in data.findall('dwd:Forecast', ns):
            param = forecast.attrib[f"{{{ns['dwd']}}}elementName"]
            try:
                column = self.ELEMENTS[param]
            except KeyError:
                continue
            values_str = self._find_text(
                forecast, 'dwd:value', ns, non_empty=True)
            converter = getattr(self, f'parse_{column}', float)
            # XXX: Roughly 10 % of our parsing time is spent here
            records[column] = [
                None if x == '-' else converter(x)
                for x in values_str.split()
            ]
            if len(records[column]) != len(timestamps):
                raise ValueError(
                    f"Expected {len(timestamps)} values for {column}, "
                    f"got {len(records[column])}"
                )
        base_record = {
            'observation_type': 'forecast',
            'source': source,
            'lat': float(lat),
            'lon': float(lon),
            'height': float(height),
            'dwd_station_id': dwd_station_id,
            'wmo_station_id': wmo_station_id,
            'station_name': station_name,
        }
        # Turn dict of lists into list of dicts
        return (
            {**base_record, **dict(zip(records, row, strict=True))}
            for row in zip(*records.values(), strict=True)
        )

    def _convert(self, value: str, converter: Callable[[str], Any]) -> Any:
        try:
            return converter(value)
        except ValueError:
            return None

    def parse_condition(self, value: str) -> str | None:
        code = int(value.split('.')[0])
        return synop_current_weather_code_to_condition(code)

    def parse_solar(self, value: str) -> float:
        return kj_per_m2_to_j_per_m2(float(value))


class SYNOPParser(Parser[SYNOPRecord]):

    mandatory_fields = [
        'wmo_station_id', 'station_name', 'lat', 'lon', 'height', 'timestamp']

    elements = {
        'cloudCoverTotal': 'cloud_cover',
        'heightOfStationGroundAboveMeanSeaLevel': 'height',
        'latitude': 'lat',
        'longitude': 'lon',
        'meteorologicalOpticalRange': 'visibility',
        'pressureReducedToMeanSeaLevel': 'pressure_msl',
        'stationOrSiteName': 'station_name',
    }
    height_field = 'heightOfSensorAboveLocalGroundOrDeckOfMarinePlatform'
    height = 2
    height_elements = {
        'airTemperature': 'temperature',
        'dewpointTemperature': 'dew_point',
        'relativeHumidity': 'relative_humidity',
    }
    time_period_field = 'timePeriod'
    time_periods = (-10, -30, -60)
    time_period_elements = {
        'globalSolarRadiationIntegratedOverPeriodSpecified': 'solar',
        'windDirection': 'wind_direction',
        'windSpeed': 'wind_speed',
        'maximumWindGustDirection': 'wind_gust_direction',
        'maximumWindGustSpeed': 'wind_gust_speed',
        'totalPrecipitationOrTotalWaterEquivalent': 'precipitation',
        'totalSunshine': 'sunshine',
    }

    # Takes no extras: an unexpected keyword stays a TypeError.
    def parse(  # type: ignore[override]
        self,
        path: StrPath,
    ) -> Iterator[SYNOPRecord]:
        self.logger.info("Parsing %s", path)
        with bz2.open(path) as f:
            if not f.read(1):
                return
            f.seek(0)
            for block in self._get_message_blocks(f):
                for message in block[-1]:
                    with suppress(SkipRecord):
                        record = self.parse_message(message)
                        self.sanitize_record(record)
                        yield cast(SYNOPRecord, record)

    def _get_message_blocks(self, f: IO[bytes]) -> Any:
        with suppress(ImportError):
            import ijson
            return ijson.items(f, 'messages.item', use_float=True)
        return json.load(f)['messages']

    def parse_message(self, message: list[Any]) -> Record:
        record = {
            'observation_type': 'synop',
        }
        self.parse_tree(record, message)
        is_complete = all(
            record.get(field) is not None for field in self.mandatory_fields)
        if not is_complete:
            self.logger.error("Skipping incomplete record: %s", record)
            raise SkipRecord
        return record

    def parse_tree(
        self,
        record: Record,
        message: list[Any],
        base: dict[str, Any] | None = None,
    ) -> None:
        data = {} if base is None else base.copy()
        for block in message:
            if isinstance(block, dict):
                key = block['key']
                value = block['value']
                data[key] = value
                if field := self.elements.get(key):
                    record[field] = value
                elif field := self.height_elements.get(key):
                    if data[self.height_field] == self.height:
                        record[field] = value
                elif field := self.time_period_elements.get(key):
                    time_period = data.get(self.time_period_field, -10)
                    if time_period in self.time_periods:
                        if field == 'sunshine' and value:
                            value *= 60
                        record[field + f'_{-time_period}'] = value
                elif parse_method := getattr(self, f'parse_{key}', None):
                    parse_method(record, data, value)
            else:
                self.parse_tree(record, block, base=data)

    def parse_minute(
        self,
        record: Record,
        data: dict[str, Any],
        value: Any,
    ) -> None:
        parts = ['year', 'month', 'day', 'hour', 'minute']
        if any(data[part] is None for part in parts):
            raise SkipRecord
        record['timestamp'] = datetime.datetime(
            data['year'], data['month'], data['day'], data['hour'],
            data['minute'], tzinfo=datetime.timezone.utc)

    def parse_stationNumber(
        self,
        record: Record,
        data: dict[str, Any],
        value: Any,
    ) -> None:
        if data['stationNumber']:
            wmo_id = f"{data['blockNumber']}{data['stationNumber']:03d}"
        elif data.get('shortStationName'):
            wmo_id = data['shortStationName']
        else:
            # TODO: Can we derive DWD ID from wigosLocalIdentifierCharacter?
            raise SkipRecord
        record['wmo_station_id'] = wmo_id
        record['dwd_station_id'] = wmo_id_to_dwd(wmo_id)

    def parse_presentWeather(
        self,
        record: Record,
        data: dict[str, Any],
        value: Any,
    ) -> None:
        # Never true, as record has no 'timePeriod' key. See
        # https://github.com/jdemaeyer/dwdparse/issues/25
        if record.get('timePeriod'):
            return
        condition = synop_current_weather_code_to_condition(value)
        # Don't overwrite any condition from pastWeather1 with None, but do
        # prioritize presentWeather if it's not None
        if condition:
            record['condition'] = condition

    def parse_pastWeather1(
        self,
        record: Record,
        data: dict[str, Any],
        value: Any,
    ) -> None:
        if value and not record.get('condition'):
            record['condition'] = synop_past_weather_code_to_condition(value)


class CurrentObservationsParser(Parser[CurrentObservationsRecord]):

    ELEMENTS = {
        'cloud_cover_total': 'cloud_cover',
        'dew_point_temperature_at_2_meter_above_ground': 'dew_point',
        'dry_bulb_temperature_at_2_meter_above_ground': 'temperature',
        'global_radiation_last_hour': 'solar',
        'horizontal_visibility': 'visibility',
        'maximum_wind_speed_last_hour': 'wind_gust_speed',
        'mean_wind_direction_during_last_10 min_at_10_meters_above_ground': (
            'wind_direction'),
        'mean_wind_speed_during last_10_min_at_10_meters_above_ground': (
            'wind_speed'),
        'precipitation_amount_last_hour': 'precipitation',
        'present_weather': 'condition',
        'pressure_reduced_to_mean_sea_level': 'pressure_msl',
        'relative_humidity': 'relative_humidity',
        'total_time_of_sunshine_during_last_hour': 'sunshine',
    }
    DATE_COLUMN = 'surface observations'
    HOUR_COLUMN = 'Parameter description'

    CONVERTERS = {
        'condition': current_observations_weather_code_to_condition,
        'dew_point': celsius_to_kelvin,
        'pressure_msl': hpa_to_pa,
        'solar': w_per_m2_to_hourly_j_per_m2,
        'sunshine': minutes_to_seconds,
        'temperature': celsius_to_kelvin,
        'visibility': km_to_m,
        'wind_speed': kmh_to_ms,
        'wind_gust_speed': kmh_to_ms,
    }

    # Takes only these extras: any other keyword stays a TypeError.
    def parse(  # type: ignore[override]
        self,
        path: StrPath,
        lat: float | None = None,
        lon: float | None = None,
        height: float | None = None,
        station_name: str | None = None,
    ) -> Iterator[CurrentObservationsRecord]:
        self.logger.info("Parsing %s", path)
        with open(path) as f:
            reader = csv.DictReader(f, delimiter=';')
            wmo_station_id = next(reader)[self.DATE_COLUMN].rstrip('_')
            dwd_station_id = wmo_id_to_dwd(wmo_station_id)
            # Skip row with German header titles
            next(reader)
            for row in reader:
                yield cast(CurrentObservationsRecord, {
                    'observation_type': 'current',
                    'lat': lat,
                    'lon': lon,
                    'height': height,
                    'dwd_station_id': dwd_station_id,
                    'wmo_station_id': wmo_station_id,
                    'station_name': station_name,
                    **self.parse_row(row)
                })

    def parse_row(self, row: dict[str, str]) -> Record:
        record: Record = {
            element: (
                None
                if row[column] == '---'
                else float(row[column].replace(',', '.')))
            for column, element in self.ELEMENTS.items()
        }
        record['timestamp'] = datetime.datetime.strptime(
            f'{row[self.DATE_COLUMN]} {row[self.HOUR_COLUMN]}',
            '%d.%m.%y %H:%M'
        ).replace(tzinfo=datetime.timezone.utc)
        self.convert_units(record)
        self.sanitize_record(record)
        return record

    def convert_units(self, record: Record) -> None:
        for element, converter in self.CONVERTERS.items():
            if record[element] is not None:
                record[element] = converter(record[element])


class ObservationsParser(Parser[_Obs_co]):

    elements: dict[str, str] = {}
    converters: dict[str, Callable[[float], Any]] = {}
    ignored_values: dict[str, list[str]] = {}

    def parse(self, path: StrPath, **extra: Any) -> Iterator[_Obs_co]:
        self.logger.info("Parsing %s", path)
        with zipfile.ZipFile(path) as zf:
            dwd_station_id = self.parse_station_id(zf, **extra)
            wmo_station_id = dwd_id_to_wmo(dwd_station_id)
            lat_lon_history = self.parse_lat_lon_history(
                zf,
                dwd_station_id,
                **extra,
            )
            for record in self.parse_records(zf, lat_lon_history, **extra):
                yield cast(_Obs_co, {
                    'observation_type': 'historical',
                    'dwd_station_id': dwd_station_id,
                    'wmo_station_id': wmo_station_id,
                    **record
                })

    def parse_station_id(self, zf: zipfile.ZipFile, **extra: Any) -> str:
        for filename in zf.namelist():
            if (m := re.match(r'Metadaten_Geographie_(\d+)\.txt', filename)):
                return m.group(1)
        raise ValueError(f"Unable to parse station ID for {zf.filename}")

    def parse_lat_lon_history(
        self,
        zf: zipfile.ZipFile,
        dwd_station_id: str,
        **extra: Any,
    ) -> LatLonHistory:
        with zf.open(f'Metadaten_Geographie_{dwd_station_id}.txt') as f:
            reader = csv.DictReader(
                io.TextIOWrapper(f, encoding='latin1'),
                delimiter=';')
            history = {}
            for row in reader:
                date_from = datetime.datetime.strptime(
                    row['von_datum'].strip(), '%Y%m%d'
                ).replace(tzinfo=datetime.timezone.utc)
                history[date_from] = (
                    float(row['Geogr.Breite']),
                    float(row['Geogr.Laenge']),
                    float(row['Stationshoehe']),
                    row['Stationsname'])
            return history

    def parse_records(
        self,
        zf: zipfile.ZipFile,
        lat_lon_history: LatLonHistory,
        **extra: Any,
    ) -> Iterator[Record]:
        product_filenames = [
            fn for fn in zf.namelist() if fn.startswith('produkt_')]
        if len(product_filenames) != 1:
            raise ValueError(
                f"Expected 1 product file, found {len(product_filenames)}"
            )
        filename = product_filenames[0]
        with zf.open(filename) as f:
            reader = csv.DictReader(
                io.TextIOWrapper(f, encoding='latin1'),
                delimiter=';')
            yield from self.parse_reader(filename, reader, lat_lon_history)

    def parse_reader(
        self,
        filename: str,
        reader: Iterable[dict[str, str]],
        lat_lon_history: LatLonHistory,
    ) -> Iterator[Record]:
        for row in reader:
            timestamp = datetime.datetime.strptime(
                row['MESS_DATUM'],
                '%Y%m%d%H',
            ).replace(
                tzinfo=datetime.timezone.utc,
            )
            if self.skip_timestamp(timestamp):
                continue
            lat, lon, height, station_name = self._station_params(
                timestamp, lat_lon_history)
            yield {
                'source': f'Observations:Recent:{filename}',
                'lat': lat,
                'lon': lon,
                'height': height,
                'station_name': station_name,
                'timestamp': timestamp,
                **self.parse_elements(row, lat, lon, height),
            }

    def _station_params(
        self,
        timestamp: datetime.datetime,
        lat_lon_history: LatLonHistory,
    ) -> tuple[float, float, float, str]:
        info = None
        for date, lat_lon_height_name in lat_lon_history.items():
            if date > timestamp:
                break
            info = lat_lon_height_name
        if info is None:
            raise ValueError(
                f"No station metadata for {timestamp.isoformat()}")
        return info

    def parse_elements(
        self,
        row: dict[str, str],
        lat: float | None,
        lon: float | None,
        height: float | None,
    ) -> Record:
        elements: Record = {
            element: (
                float(row[element_key])
                if row[element_key].strip() != '-999'
                and row[element_key].strip() not in self.ignored_values.get(
                    element, [])
                else None)
            for element, element_key in self.elements.items()
        }
        for element, converter in self.converters.items():
            if elements[element] is not None:
                elements[element] = converter(elements[element])
        return elements

    def skip_timestamp(self, timestamp: datetime.datetime) -> bool:
        return False


class TenMinutesObservationsParser(ObservationsParser[_Obs_co]):

    META_DATA_URL: str | None = None
    TRIGGER_MINUTE = 0

    def get_extra_urls(self, path: StrPath) -> dict[str, str]:
        with zipfile.ZipFile(path) as zf:
            dwd_station_id = self.parse_station_id(zf)
        return {
            # Every subclass sets META_DATA_URL.
            'meta_path': self.META_DATA_URL.format(  # type: ignore[union-attr]
                dwd_station_id=dwd_station_id,
            ),
        }

    def parse_station_id(self, zf: zipfile.ZipFile, **extra: Any) -> str:
        for filename in zf.namelist():
            if (m := re.match(r'produkt_.*_(\d+)\.txt', filename)):
                return m.group(1)
        raise ValueError(f"Unable to parse station ID for {zf.filename}")

    def parse_lat_lon_history(
        self,
        zf: zipfile.ZipFile,
        dwd_station_id: str,
        **extra: Any,
    ) -> LatLonHistory:
        if 'meta_path' not in extra:
            raise ValueError(
                f"Must supply a `meta_path` keyword argument for "
                f"{self.__class__.__name__}",
            )
        with zipfile.ZipFile(extra['meta_path']) as meta_zf:
            return super().parse_lat_lon_history(meta_zf, dwd_station_id)

    def parse_reader(
        self,
        filename: str,
        reader: Iterable[dict[str, str]],
        lat_lon_history: LatLonHistory,
    ) -> Iterator[Record]:
        hour_values = []
        for row in reader:
            timestamp = datetime.datetime.strptime(
                row['MESS_DATUM'],
                '%Y%m%d%H%M',
            ).replace(
                tzinfo=datetime.timezone.utc,
            )
            if self.skip_timestamp(timestamp + datetime.timedelta(minutes=50)):
                continue
            # XXX: Station parameters are currently not supported for
            #      10-minute parsers
            hour_values.append(self.parse_elements(row, None, None, None))
            if timestamp.minute == self.TRIGGER_MINUTE:
                if self.TRIGGER_MINUTE > 30:
                    # Likely triggered at :50, round to next full hour
                    timestamp += datetime.timedelta(
                        minutes=60 - self.TRIGGER_MINUTE,
                    )
                elif self.TRIGGER_MINUTE:
                    timestamp = timestamp.replace(minute=0)
                yield self._make_record(
                    timestamp, hour_values, filename, lat_lon_history)
                hour_values.clear()

    def _make_record(
        self,
        timestamp: datetime.datetime,
        hour_values: list[Record],
        filename: str,
        lat_lon_history: LatLonHistory,
    ) -> Record:
        raise NotImplementedError


class CloudCoverObservationsParser(
        ObservationsParser[CloudCoverObservationsRecord]):

    elements = {
        'cloud_cover': ' V_N',
    }
    ignored_values = {
        'cloud_cover': ['-1', '9'],
    }
    converters = {
        'cloud_cover': eighths_to_percent,
    }


class DewPointObservationsParser(
        ObservationsParser[DewPointObservationsRecord]):

    elements = {
        'dew_point': '  TD',
    }
    converters = {
        'dew_point': celsius_to_kelvin,
    }


class TemperatureObservationsParser(
        ObservationsParser[TemperatureObservationsRecord]):

    elements = {
        'relative_humidity': 'RF_TU',
        'temperature': 'TT_TU',
    }
    converters = {
        'temperature': celsius_to_kelvin,
    }


class PrecipitationObservationsParser(
        ObservationsParser[PrecipitationObservationsRecord]):

    elements = {
        'precipitation': '  R1',
        'condition': 'WRTR',
    }
    converters = {
        'condition': synop_form_of_precipitation_code_to_condition,
    }

    def parse_reader(
        self,
        filename: str,
        reader: Iterable[dict[str, str]],
        lat_lon_history: LatLonHistory,
    ) -> Iterator[Record]:
        # XXX: WRTR is missing every third hour, we fill it up from the
        #      previous or next row where sensible
        return super().parse_reader(
            filename,
            itertools.starmap(self.fill_wrtr, self.with_neighbors(reader)),
            lat_lon_history,
        )

    def with_neighbors(
        self,
        it: Iterable[_T],
    ) -> Iterator[tuple[_T | None, _T, _T | None]]:
        """
        'ABCDEF' -> (None, 'A', 'B'), ('A', 'B', 'C'), ..., ('E', 'F', None)
        """
        a, b, c = itertools.tee(it, 3)
        next(c, None)
        return zip(
            itertools.chain([None], a),
            b,
            itertools.chain(c, [None]),
            strict=False,  # Iterables differ in length on purpose
        )

    def fill_wrtr(
        self,
        last_row: dict[str, str] | None,
        row: dict[str, str],
        next_row: dict[str, str] | None,
    ) -> dict[str, str]:
        if row['WRTR'] != '-999':
            pass
        elif row['RS_IND'].strip() == '0':
            row['WRTR'] = '0'
        elif last_row and last_row['RS_IND'].strip() == '1':
            row['WRTR'] = last_row['WRTR']
        elif next_row and next_row['RS_IND'].strip() == '1':
            row['WRTR'] = next_row['WRTR']
        else:
            row['WRTR'] = '9'
        return row


class VisibilityObservationsParser(
        ObservationsParser[VisibilityObservationsRecord]):

    elements = {
        'visibility': 'V_VV',
    }
    converters = {
        'visibility': int,
    }


class WindObservationsParser(
        ObservationsParser[WindObservationsRecord]):

    elements = {
        'wind_speed': '   F',
        'wind_direction': '   D',
    }
    converters = {
        'wind_direction': int,
    }
    ignored_values = {
        'wind_direction': ['990'],
    }


class WindGustsObservationsParser(
        TenMinutesObservationsParser[WindGustsObservationsRecord]):

    META_DATA_URL = (
        'https://opendata.dwd.de/climate_environment/CDC/observations_germany/'
        'climate/10_minutes/extreme_wind/meta_data/'
        'Meta_Daten_zehn_min_fx_{dwd_station_id}.zip')

    elements = {
        'wind_gust_direction': 'DX_10',
        'wind_gust_speed': 'FX_10',
    }

    def _make_record(
        self,
        timestamp: datetime.datetime,
        hour_values: list[Record],
        filename: str,
        lat_lon_history: LatLonHistory,
    ) -> Record:
        lat, lon, height, station_name = self._station_params(
            timestamp, lat_lon_history)
        hour_values = [x for x in hour_values if x['wind_gust_speed']]
        if hour_values:
            max_value = max(hour_values, key=lambda v: v['wind_gust_speed'])
            direction = max_value['wind_gust_direction']
            speed = max_value['wind_gust_speed']
        else:
            direction = None
            speed = None
        return {
            'source': f'Observations:Recent:{filename}',
            'lat': lat,
            'lon': lon,
            'height': height,
            'station_name': station_name,
            'timestamp': timestamp,
            'wind_gust_direction': direction,
            'wind_gust_speed': speed,
        }


class SunshineObservationsParser(
        ObservationsParser[SunshineObservationsRecord]):

    elements = {
        'sunshine': 'SD_SO',
    }
    converters = {
        'sunshine': minutes_to_seconds,
    }


class PressureObservationsParser(
        ObservationsParser[PressureObservationsRecord]):

    elements = {
        'pressure_msl': '   P',
        'pressure_station': '  P0',
    }
    converters = {
        'pressure_msl': hpa_to_pa,
        'pressure_station': hpa_to_pa,
    }

    def parse_elements(
        self,
        row: dict[str, str],
        lat: float | None,
        lon: float | None,
        height: float | None,
    ) -> Record:
        elements = super().parse_elements(row, lat, lon, height)
        if not elements['pressure_msl'] and elements['pressure_station']:
            if height is None:
                raise ValueError(
                    "Cannot approximate pressure_msl without a height")
            # Some stations do not record reduced pressure, but do record
            # pressure at station height. We can approximate the pressure at
            # mean sea level through the barometric formula. The error of this
            # approximation could be reduced if we had the current temperature.
            # We also treat `pressure_msl == 0` as a data error and fall
            # through to approximation.
            elements['pressure_msl'] = int(round(
                elements['pressure_station']
                * (1 - .0065 * height / 288.15) ** -5.255,
                -1))
        del elements['pressure_station']
        return elements


class SolarRadiationObservationsParser(
        TenMinutesObservationsParser[SolarRadiationObservationsRecord]):

    META_DATA_URL = (
        'https://opendata.dwd.de/climate_environment/CDC/observations_germany/'
        'climate/10_minutes/solar/meta_data/'
        'Meta_Daten_zehn_min_sd_{dwd_station_id}.zip')

    # It seems that the measurement rows contain the global irradiance for the
    # NEXT ten minutes -- at least then the values align with
    # "global_radiation_last_hour" from the current observations
    TRIGGER_MINUTE = 50

    elements = {
        'solar': 'GS_10',
    }
    converters = {
        'solar': j_per_cm2_to_j_per_m2,
    }

    def _make_record(
        self,
        timestamp: datetime.datetime,
        hour_values: list[Record],
        filename: str,
        lat_lon_history: LatLonHistory,
    ) -> Record:
        lat, lon, height, station_name = self._station_params(
            timestamp, lat_lon_history)
        solar = None
        for values in hour_values:
            if values['solar'] is not None:
                solar = (solar or 0) + values['solar']
        return {
            'source': f'Observations:Recent:{filename}',
            'lat': lat,
            'lon': lon,
            'height': height,
            'station_name': station_name,
            'timestamp': timestamp,
            'solar': solar,
        }


class RADOLANParser(Parser[RadarRecord]):

    PRODUCT = 'RV'
    WMO_ID = '10000'  # WMO ID for composite products
    HEIGHT = 1200
    WIDTH = 1100
    INTERVAL = 5
    PRECISION = 'E-02'
    BYTES_PER_PIXEL = 2
    ARRAY_TYPE = 'H'
    FIELD_NAME = 'precipitation_5'

    @property
    def data_length(self) -> int:
        return self.BYTES_PER_PIXEL * self.HEIGHT * self.WIDTH

    # Takes no extras: an unexpected keyword stays a TypeError.
    def parse(  # type: ignore[override]
        self,
        path: StrPath,
    ) -> Iterator[RadarRecord]:
        with tarfile.open(path, 'r:bz2') as tar:
            for filename in sorted(tar.getnames()):
                f = tar.extractfile(filename)
                if f is None:
                    continue
                yield cast(RadarRecord, self.parse_single(f))

    def parse_single(self, f: IO[bytes]) -> Record:
        product, timestamp, offset = self.parse_header(f)
        data = self.parse_data(f)
        return {
            'observation_type': 'radar',
            'source': f'RADOLAN::{product}::{timestamp.isoformat()}',
            'timestamp': timestamp + offset,
            **data,
        }

    def parse_header(
        self,
        f: IO[bytes],
    ) -> tuple[str, datetime.datetime, datetime.timedelta]:
        header = ''
        while (ch := f.read(1)) != b'\x03':
            header += ch.decode()
        # Product type
        product = header[:2]
        if product != self.PRODUCT:
            raise ValueError(
                f"Expected product {self.PRODUCT}, got {product!r}")
        # WMO ID should be 10000 for composite
        if header[8:13] != self.WMO_ID:
            raise ValueError(
                f"Expected WMO ID {self.WMO_ID}, got {header[8:13]!r}")
        timestamp = datetime.datetime.strptime(
            header[2:8] + header[13:17],
            '%d%H%M%m%y',
        ).replace(
            tzinfo=datetime.timezone.utc,
        )
        # 1200 km x 1100 km grid
        if f'GP{self.HEIGHT}x{self.WIDTH}' not in header:
            raise ValueError(
                f"Expected grid GP{self.HEIGHT}x{self.WIDTH} in header")
        # 2 bytes per cell
        expected_bytes = self.data_length + len(header) + 1
        if f'BY{expected_bytes:10d}' not in header:
            raise ValueError(
                f"Expected byte count BY{expected_bytes} in header")
        # Integers represent 0.01 mm
        if f'PR{self.PRECISION:>5s}' not in header:
            raise ValueError(
                f"Expected precision PR{self.PRECISION} in header")
        # Five minute interval
        if f'INT{self.INTERVAL:4d}' not in header:
            raise ValueError(
                f"Expected interval INT{self.INTERVAL} in header")
        offset_match = re.search(r'VV([ \d]{4})', header)
        if offset_match is None:
            raise ValueError("Expected forecast offset VV in header")
        offset_minutes = int(offset_match.group(1))
        offset = datetime.timedelta(minutes=offset_minutes)
        return product, timestamp, offset

    def parse_data(self, f: IO[bytes]) -> Record:
        buf = f.read()
        if len(buf) != self.data_length:
            raise ValueError(
                f"Expected {self.data_length} bytes of grid data, "
                f"got {len(buf)}")
        raw = array.array(self.ARRAY_TYPE)
        if raw.itemsize != self.BYTES_PER_PIXEL:
            raise RuntimeError(
                f"Expected {self.BYTES_PER_PIXEL}-byte array items, "
                f"got {raw.itemsize} (architecture mismatch)")
        raw.frombytes(buf)
        if sys.byteorder != 'little':
            raw.byteswap()
        return {
            self.FIELD_NAME: self.process_raw_data(raw),
        }

    def process_raw_data(self, raw: Sequence[int]) -> list[list[float | None]]:
        multiplier = float('1' + self.PRECISION)
        return [
            [
                x * multiplier if x < 4096 else None
                for x in raw[row*self.WIDTH:(row+1)*self.WIDTH]
            ]
            for row in reversed(range(self.HEIGHT))
        ]


class RadarParser(Parser[RadarRecord]):

    PRODUCT = 'RV'
    PRODUCT_NAME = 'RV_top_view'
    HEIGHT = 1200
    WIDTH = 1100
    PRECISION: int | None = 3
    FIELD_NAME = 'precipitation_5'

    # Takes no extras: an unexpected keyword stays a TypeError.
    def parse(  # type: ignore[override]
        self,
        path: StrPath,
    ) -> Iterator[RadarRecord]:
        with tarfile.open(path, 'r') as tar:
            for filename in sorted(tar.getnames()):
                f = tar.extractfile(filename)
                if f is None:
                    continue
                yield cast(RadarRecord, self.parse_single(f))

    def parse_single(self, f: IO[bytes]) -> Record:
        try:
            import h5py
        except ModuleNotFoundError:
            try:
                import pyfive as h5py
            except ModuleNotFoundError:
                raise RuntimeError(
                    "Parsing HDF5 composite radar data requires either h5py "
                    "or pyfive",
                ) from None

        f = h5py.File(io.BytesIO(f.read()))
        self.verify_meta(f)
        timestamp = self.parse_timestamp(f)
        data_timestamp = self.parse_data_timestamp(f)
        data = self.parse_data(f)
        return {
            'observation_type': 'radar',
            'source': f'RADARCOMP::{self.PRODUCT}::{timestamp.isoformat()}',
            'timestamp': data_timestamp,
            **data,
        }

    def verify_meta(self, f: Any) -> None:
        prodname = f['dataset1/what'].attrs['prodname']
        if prodname.decode() != self.PRODUCT_NAME:
            raise ValueError(
                f"Expected product {self.PRODUCT_NAME}, "
                f"got {prodname.decode()!r}")
        if f['what'].attrs['object'] != b'COMP':
            raise ValueError("Expected COMP object type")
        xsize = f['where'].attrs['xsize']
        ysize = f['where'].attrs['ysize']
        if xsize != self.WIDTH or ysize != self.HEIGHT:
            raise ValueError(
                f"Expected {self.WIDTH}x{self.HEIGHT} grid, "
                f"got {xsize}x{ysize}")
        shape = f['dataset1/data1/data'].shape
        if shape != (self.HEIGHT, self.WIDTH):
            raise ValueError(
                f"Expected data shape ({self.HEIGHT}, {self.WIDTH}), "
                f"got {shape}")

    def _parse_ts(self, date_str: bytes, time_str: bytes) -> datetime.datetime:
        return datetime.datetime.strptime(
            (date_str + time_str).decode(),
            '%Y%m%d%H%M%S',
        ).replace(
            tzinfo=datetime.timezone.utc,
        )

    def parse_timestamp(self, f: Any) -> datetime.datetime:
        return self._parse_ts(
            f['what'].attrs['date'],
            f['what'].attrs['time'],
        )

    def parse_data_timestamp(self, f: Any) -> datetime.datetime:
        return self._parse_ts(
            f['dataset1/what'].attrs['enddate'],
            f['dataset1/what'].attrs['endtime'],
        )

    def parse_data(self, f: Any) -> Record:
        raw = f['dataset1/data1/data'][:]
        nodata = f['dataset1/data1/what'].attrs.get('nodata')
        gain = f['dataset1/data1/what'].attrs.get('gain')
        offset = f['dataset1/data1/what'].attrs.get('offset')
        return {
            self.FIELD_NAME: self.process_raw_data(raw, nodata, gain, offset),
        }

    def process_raw_data(
        self,
        raw: Any,
        nodata: Any,
        gain: Any,
        offset: Any,
    ) -> Any:
        import numpy as np
        raw = raw.astype(float)
        if nodata is not None:
            raw[raw == nodata] = np.nan
        if gain is not None:
            raw *= gain
            if offset:
                # XXX: Unsure why/if we need this "+ gain", but it seems to fix
                #      the WN (reflectivity) data while also still properly
                #      parsing the RV etc. (precipitation) data
                raw += offset + gain
        if self.PRECISION is not None:
            raw = raw.round(self.PRECISION)
        return self.serialize(raw)

    def serialize(self, arr: Any) -> Any:
        import numpy as np
        return cast(Any, np.where(np.isnan(arr), None, arr)).tolist()


class CAPParser(Parser[CAPRecord]):

    ns = {
        'cap': 'urn:oasis:names:tc:emergency:cap:1.2',
    }

    TAG_MAP = {
        'de': {
            'event': 'event_de',
            'headline': 'headline_de',
            'description': 'description_de',
            'instruction': 'instruction_de',
        },
        'en': {
            'event': 'event_en',
            'headline': 'headline_en',
            'description': 'description_en',
            'instruction': 'instruction_en',
            'category': 'category',
            'responseType': 'response_type',
            'urgency': 'urgency',
            'severity': 'severity',
            'certainty': 'certainty',
            'effective': 'effective',
            'onset': 'onset',
            'expires': 'expires',
        }
    }
    OPTIONAL_FIELDS = [
        'expires',
    ]
    TOKEN_FIELDS = [
        'category',
        'certainty',
        'response_type',
        'severity',
        'urgency',
    ]
    TIMESTAMP_FIELDS = [
        'effective',
        'onset',
        'expires',
    ]

    # Takes no extras: an unexpected keyword stays a TypeError.
    def parse(  # type: ignore[override]
        self,
        path: StrPath,
    ) -> Iterator[CAPRecord]:
        self.logger.info("Parsing %s", path)
        with zipfile.ZipFile(path) as zf:
            for info in zf.infolist():
                with zf.open(info) as f:
                    yield cast(CAPRecord, self.parse_event(f))

    def parse_event(self, f: IO[bytes]) -> Record:
        event: Record = {}
        for _, element in ET.iterparse(f):
            if self._is_tag(element, 'cap:info', self.ns):
                self._parse_info(event, element)
                element.clear()
            elif self._is_tag(element, 'cap:alert', self.ns):
                event['id'] = self._find_text(
                    element,
                    'cap:identifier',
                    self.ns,
                    non_empty=True,
                ).rsplit('.', 1)[0]
            elif self._is_tag(element, 'cap:status', self.ns):
                event['status'] = self._non_empty(
                    element.text, 'cap:status').lower()
        self.sanitize_event(event)
        return event

    def _parse_info(self, event: Record, element: ET.Element) -> None:
        lang = self._find_text(
            element, 'cap:language', self.ns, non_empty=True).split('-')[0]
        tag_map = self.TAG_MAP.get(lang, {})
        for tag, field in tag_map.items():
            e = element.find(f'cap:{tag}', self.ns)
            if e is not None:
                event[field] = e.text
            elif field in self.OPTIONAL_FIELDS:
                event[field] = None
            else:
                raise ValueError("Unable to find <%s>" % tag)
        if 'event_code' not in event:
            event['event_code'] = self._parse_event_code(element)
        if 'warn_cell_ids' not in event:
            event['warn_cell_ids'] = list(self._parse_warn_cell_ids(element))

    def _parse_event_code(self, element: ET.Element) -> int | None:
        for ec_element in element.findall('cap:eventCode', self.ns):
            name = self._find_text(ec_element, 'cap:valueName', self.ns)
            if name == 'II':
                return int(self._find_text(
                    ec_element, 'cap:value', self.ns, non_empty=True))
        return None

    def _parse_warn_cell_ids(self, element: ET.Element) -> Iterator[int]:
        for gc_element in element.findall('cap:area/cap:geocode', self.ns):
            name = self._find_text(gc_element, 'cap:valueName', self.ns)
            if name == 'WARNCELLID':
                yield int(self._find_text(
                    gc_element, 'cap:value', self.ns, non_empty=True))

    def sanitize_event(self, event: Record) -> None:
        for field in self.TOKEN_FIELDS:
            if event[field] is None:
                continue
            event[field] = event[field].lower()
        for field in self.TIMESTAMP_FIELDS:
            if event[field] is None:
                continue
            event[field] = datetime.datetime.fromisoformat(event[field])


def get_parser(filename: str) -> type[Parser[Any]] | None:
    parsers = {
        r'DE1200_RV': RADOLANParser,
        r'MOSMIX_': MOSMIXParser,
        r'Z__C_EDZW_\d+_.*\.json\.bz2$': SYNOPParser,
        r'Z_CAP_.*\.zip': CAPParser,
        r'\w{5}-BEOB\.csv$': CurrentObservationsParser,
        'composite_rv_': RadarParser,
        'stundenwerte_FF_': WindObservationsParser,
        'stundenwerte_N_': CloudCoverObservationsParser,
        'stundenwerte_P0_': PressureObservationsParser,
        'stundenwerte_RR_': PrecipitationObservationsParser,
        'stundenwerte_SD_': SunshineObservationsParser,
        'stundenwerte_TD_': DewPointObservationsParser,
        'stundenwerte_TU_': TemperatureObservationsParser,
        'stundenwerte_VV_': VisibilityObservationsParser,
        '10minutenwerte_extrema_wind_': WindGustsObservationsParser,
        '10minutenwerte_SOLAR_': SolarRadiationObservationsParser,
    }
    for pattern, parser in parsers.items():
        if re.match(pattern, filename):
            return parser
    return None
