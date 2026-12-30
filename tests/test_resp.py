import pytest

from cache.protocol.resp import ProtocolError, RespError, RespParser, encode


@pytest.mark.parametrize(
    "value, wire",
    [
        ("OK", b"+OK\r\n"),
        (RespError("ERR boom"), b"-ERR boom\r\n"),
        (42, b":42\r\n"),
        (-2, b":-2\r\n"),
        (b"hello", b"$5\r\nhello\r\n"),
        (b"", b"$0\r\n\r\n"),
        (None, b"$-1\r\n"),
        ([b"SET", b"k"], b"*2\r\n$3\r\nSET\r\n$1\r\nk\r\n"),
        ([], b"*0\r\n"),
    ],
)
def test_encode(value, wire):
    assert encode(value) == wire


@pytest.mark.parametrize(
    "value",
    ["OK", RespError("ERR x"), 7, b"bin\r\nary\x00", None, [b"a", [1, b"b"], None], []],
)
def test_round_trip(value):
    parser = RespParser()
    assert parser.feed(encode(value)) == [value]


def test_partial_frames_at_every_split_point():
    wire = encode([b"SET", b"key", b"value", b"PX", b"1000"])
    for i in range(1, len(wire)):
        parser = RespParser()
        assert parser.feed(wire[:i]) == []
        assert parser.feed(wire[i:]) == [[b"SET", b"key", b"value", b"PX", b"1000"]]


def test_multiple_frames_in_one_chunk():
    parser = RespParser()
    frames = parser.feed(encode([b"PING"]) + encode("OK") + encode(5))
    assert frames == [[b"PING"], "OK", 5]


def test_resp_error_equality_and_message():
    assert RespError("ERR a") == RespError("ERR a")
    assert str(RespError("READONLY no")) == "READONLY no"


@pytest.mark.parametrize("wire", [b"?what\r\n", b"$abc\r\n", b":notint\r\n", b"*x\r\n", b"$3\r\nabcd\r\n"])
def test_malformed_input_raises(wire):
    with pytest.raises(ProtocolError):
        RespParser().feed(wire)
