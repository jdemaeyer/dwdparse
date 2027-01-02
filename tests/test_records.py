import datetime
import types
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import (
    NotRequired,
    Required,
    TypedDict,
    Union,
    get_args,
    get_origin,
    get_type_hints,
    is_typeddict,
)

import pytest

from dwdparse import parsers
from dwdparse.parsers import (
    CAPParser,
    CloudCoverObservationsParser,
    CurrentObservationsParser,
    DewPointObservationsParser,
    MOSMIXParser,
    PrecipitationObservationsParser,
    PressureObservationsParser,
    RadarParser,
    RADOLANParser,
    SolarRadiationObservationsParser,
    SunshineObservationsParser,
    SYNOPParser,
    TemperatureObservationsParser,
    VisibilityObservationsParser,
    WindGustsObservationsParser,
    WindObservationsParser,
)

from .utils import ParserClass


# Longer lists, such as the rows and cells of a radar grid, are checked
# at about this many evenly spaced items and their last one
MAX_LIST_ITEMS = 100


def type_errors(value: object, tp: object, where: str) -> list[str]:
    """Why `value` is not of type `tp`, as a list of messages."""
    origin = get_origin(tp)
    if origin in (NotRequired, Required):
        return type_errors(value, get_args(tp)[0], where)
    if origin in (Union, types.UnionType):
        if any(not type_errors(value, arg, where) for arg in get_args(tp)):
            return []
        return [f"{where}: {value!r} is not {tp}"]
    if origin is list:
        if not isinstance(value, list):
            return [f"{where}: {value!r} is not a list"]
        (item_tp,) = get_args(tp)
        step = max(1, len(value) // MAX_LIST_ITEMS)
        indices = sorted({*range(0, len(value), step), len(value) - 1})
        return [
            error
            for i in indices if i >= 0
            for error in type_errors(value[i], item_tp, f"{where}[{i}]")
        ]
    if tp is float:
        # As for type checkers, an int is fine where a float is expected
        ok = isinstance(value, (int, float)) and not isinstance(value, bool)
    elif tp is int:
        ok = isinstance(value, int) and not isinstance(value, bool)
    elif tp is type(None):
        ok = value is None
    else:
        assert isinstance(tp, type)
        ok = isinstance(value, tp)
    return [] if ok else [f"{where}: {value!r} is not {tp.__name__}"]


def record_errors(
    record: Mapping[str, object], record_type: type,
) -> list[str]:
    """Why `record` does not conform to the TypedDict `record_type`."""
    assert is_typeddict(record_type)
    hints = get_type_hints(record_type, include_extras=True)
    required: frozenset[str] = vars(record_type)['__required_keys__']
    errors = [
        f"missing key {key}"
        for key in sorted(required - record.keys())
    ]
    errors += [
        f"undeclared key {key}" for key in sorted(record.keys() - hints.keys())
    ]
    for key, value in record.items():
        if key in hints:
            errors += type_errors(value, hints[key], key)
    return errors


def record_type_of(parser_cls: ParserClass) -> type:
    """The record type `parser_cls` declares, e.g. MOSMIXRecord."""
    (base,) = vars(parser_cls)['__orig_bases__']
    (record_type,) = get_args(base)
    if 'parse' in vars(parser_cls):
        # The own `parse` must promise the same type
        hint = get_type_hints(parser_cls.parse)['return']
        assert get_origin(hint) is Iterator
        assert get_args(hint) == (record_type,)
    assert isinstance(record_type, type)
    return record_type


class Example(TypedDict):
    name: str
    value: float
    count: int
    when: datetime.datetime
    note: NotRequired[str | None]
    grid: list[list[float | None]]


EXAMPLE = {
    'name': 'a',
    'value': 1.5,
    'count': 2,
    'when': datetime.datetime(2023, 4, 12, tzinfo=datetime.timezone.utc),
    'grid': [[1.5, None], []],
}


@pytest.mark.parametrize('record', [
    EXAMPLE,
    {**EXAMPLE, 'value': 1},
    {**EXAMPLE, 'note': None},
    {**EXAMPLE, 'note': 'text'},
])
def test_record_errors_accepts_conforming_record(
    record: Mapping[str, object],
) -> None:
    assert record_errors(record, Example) == []


@pytest.mark.parametrize('record', [
    pytest.param(
        {k: v for k, v in EXAMPLE.items() if k != 'name'}, id='missing-key'),
    pytest.param({**EXAMPLE, 'other': 1}, id='undeclared-key'),
    pytest.param({**EXAMPLE, 'name': 1}, id='wrong-type'),
    pytest.param({**EXAMPLE, 'value': None}, id='none-not-allowed'),
    pytest.param({**EXAMPLE, 'value': True}, id='bool-for-float'),
    pytest.param({**EXAMPLE, 'count': False}, id='bool-for-int'),
    pytest.param({**EXAMPLE, 'count': 2.0}, id='float-for-int'),
    pytest.param(
        {**EXAMPLE, 'when': datetime.date(2023, 4, 12)}, id='date'),
    pytest.param({**EXAMPLE, 'note': 1}, id='wrong-not-required'),
    pytest.param({**EXAMPLE, 'grid': [1.5]}, id='flat-grid'),
    pytest.param({**EXAMPLE, 'grid': [[1.5, '2']]}, id='wrong-cell'),
])
def test_record_errors_rejects_wrong_record(
    record: Mapping[str, object],
) -> None:
    assert record_errors(record, Example) != []


META_PATHS: dict[ParserClass, str] = {
    WindGustsObservationsParser: (
        'observations_recent_extrema_wind_akt_meta.zip'),
    SolarRadiationObservationsParser: 'Meta_Daten_zehn_min_sd_01766.zip',
}

CASES: list[tuple[ParserClass, str]] = [
    (MOSMIXParser, 'MOSMIX_L_LATEST.kmz'),
    (SYNOPParser, 'synop.json.bz2'),
    (CurrentObservationsParser, '10315-BEOB.csv'),
    (CloudCoverObservationsParser, 'observations_recent_N_akt.zip'),
    (DewPointObservationsParser, 'observations_recent_TD_akt.zip'),
    (TemperatureObservationsParser, 'observations_recent_TU_akt.zip'),
    (PrecipitationObservationsParser, 'observations_recent_RR_akt.zip'),
    (VisibilityObservationsParser, 'observations_recent_VV_akt.zip'),
    (WindObservationsParser, 'observations_recent_FF_akt.zip'),
    (WindObservationsParser,
     'observations_recent_FF_location_change_akt.zip'),
    (WindGustsObservationsParser,
     'observations_recent_extrema_wind_akt.zip'),
    (SunshineObservationsParser, 'observations_recent_SD_akt.zip'),
    (PressureObservationsParser, 'observations_recent_P0_hist.zip'),
    (SolarRadiationObservationsParser, '10minutenwerte_SOLAR_01766_now.zip'),
    (RADOLANParser, 'DE1200_RV2305081330.tar.bz2'),
    (RadarParser, 'composite_rv_20250923_0855.tar'),
    (CAPParser,
     'Z_CAP_C_EDZW_LATEST_PVW_STATUS_PREMIUMDWD_COMMUNEUNION_MUL.zip'),
    (CAPParser, 'Z_CAP_with_test.zip'),
]


@pytest.mark.parametrize(
    'parser_cls, filename', CASES, ids=lambda v: getattr(v, '__name__', v))
def test_records_conform_to_record_type(
    parser_cls: ParserClass, filename: str, data_dir: Path,
) -> None:
    record_type = record_type_of(parser_cls)
    extra = {}
    if parser_cls in META_PATHS:
        extra['meta_path'] = data_dir / META_PATHS[parser_cls]
    records = list(parser_cls().parse(data_dir / filename, **extra))
    assert records
    for record in records:
        assert type(record) is dict
        assert record_errors(record, record_type) == []


def test_current_observations_records_conform_with_station_params(
    data_dir: Path,
) -> None:
    record_type = record_type_of(CurrentObservationsParser)
    records = list(CurrentObservationsParser().parse(
        data_dir / '10315-BEOB.csv',
        lat=10.1, lon=20.2, height=30, station_name='Muenster'))
    assert records
    for record in records:
        assert record_errors(record, record_type) == []


def test_every_parser_has_a_case() -> None:
    parser_classes = {
        obj for obj in vars(parsers).values()
        if isinstance(obj, type) and issubclass(obj, parsers.Parser)
    }
    abstract = {
        parsers.Parser,
        parsers.ObservationsParser,
        parsers.TenMinutesObservationsParser,
    }
    assert parser_classes - abstract == {cls for cls, _ in CASES}
