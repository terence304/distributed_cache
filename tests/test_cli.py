import pytest

from cache.cli import parse_addr, parse_size


@pytest.mark.parametrize("text, expected", [("1024", 1024), ("100MB", 100 * 1024**2), ("1.5gb", int(1.5 * 1024**3)),
                                            ("64K", 64 * 1024), ("2G", 2 * 1024**3)])
def test_parse_size(text, expected):
    assert parse_size(text) == expected


def test_parse_addr():
    assert parse_addr("127.0.0.1:7000") == ("127.0.0.1", 7000)
