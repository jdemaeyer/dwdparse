from collections.abc import Mapping

from dwdparse.parsers import Parser


ParserClass = type[Parser[Mapping[str, object]]]


def is_subset(
    subset_dict: Mapping[str, object],
    full_dict: Mapping[str, object],
) -> bool:
    return subset_dict == {k: full_dict[k] for k in subset_dict}
