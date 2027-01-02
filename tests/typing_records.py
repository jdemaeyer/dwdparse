"""Static checks for parser consumers, run by mypy only."""
from collections.abc import Iterator
from typing import assert_type

from dwdparse.parsers import (
    MOSMIXParser,
    ObservationsParser,
    Parser,
    TemperatureObservationsParser,
)
from dwdparse.records import MOSMIXRecord, TemperatureObservationsRecord


def check_parser_types(path: str) -> None:
    assert_type(MOSMIXParser().parse(path), Iterator[MOSMIXRecord])
    records = TemperatureObservationsParser().parse(path)
    assert_type(records, Iterator[TemperatureObservationsRecord])


# Strict mypy reports unused ignores if either bound is lost.
invalid_parser: Parser[int]  # type: ignore[type-var]
invalid_observations: ObservationsParser[MOSMIXRecord]  # type: ignore[type-var]
