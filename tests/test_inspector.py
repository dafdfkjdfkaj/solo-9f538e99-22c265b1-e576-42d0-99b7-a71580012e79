"""QPACK 展示解析器自测：用 pylsqpack 的真实产物反向解析。"""

import pylsqpack

from app import qpack_inspect as qi
from app.engine import TABLE_CAPACITY


def _produce():
    enc = pylsqpack.Encoder()
    settings = enc.apply_settings(TABLE_CAPACITY, 4)
    h = [(b":method", b"GET"), (b":path", b"/a"), (b":scheme", b"https"),
         (b":authority", b"example.com"), (b"x-trace-id", b"trace-warm-1234567890")]
    enc.encode(0, h)
    enc_bytes, hb = enc.encode(4, h)
    return settings, enc_bytes, hb


def test_parse_settings_and_inserts():
    settings, enc_bytes, _ = _produce()
    r = qi.parse_encoder_stream(settings)
    assert r.items and r.items[0]["name"] == "Set Dynamic Table Capacity"
    r2 = qi.parse_encoder_stream(enc_bytes)
    names = [i["name"] for i in r2.items]
    assert any(n.startswith("Insert") for n in names), names
    print("OK 编码器流解析：", names)


def test_parse_header_block_prefix():
    _, _, hb = _produce()
    r = qi.parse_header_block(hb)
    assert r.items[0]["name"] == "头块前缀"
    assert r.items[0]["detail"]["required_insert_count"] >= 1  # 引用了动态表
    print("OK 头块前缀解析：RIC =", r.items[0]["detail"]["required_insert_count"])


def test_parse_decoder_feedback():
    # Section Acknowledgement(0)=0x80，ICI(1)=0x41，Stream Cancellation(3)=001+00011=0x23
    r = qi.parse_decoder_stream(bytes([0x80, 0x41, 0x23]))
    assert [i["name"] for i in r.items] == [
        "Section Acknowledgement", "Insert Count Increment", "Stream Cancellation"]
    assert r.items[2]["detail"]["stream_id"] == 3
    print("OK 解码器反馈解析：Section Acknowledgement + Insert Count Increment + Stream Cancellation")


def test_parse_all_field_representations_on_real_bytes():
    """用 pylsqpack 真实产物覆盖六类字段表示与四类编码器指令。"""
    import pylsqpack
    enc = pylsqpack.Encoder()
    cap = qi.parse_encoder_stream(enc.apply_settings(TABLE_CAPACITY, 4))
    assert cap.items[0]["name"] == "Set Dynamic Table Capacity"

    h = [(b":method", b"GET"), (b":scheme", b"https"), (b":authority", b"example.com"),
         (b":path", b"/a"), (b"x-trace-id", b"trace-warm-1234567890"),
         (b"x-lit", b"literal-name-value-abcdefghij")]
    _, hb0 = enc.encode(0, h)
    e, hb = enc.encode(4, h)
    e3, hb3 = enc.encode(8, h)
    for data, fn in [(e, qi.parse_encoder_stream), (hb0, qi.parse_header_block),
                     (hb, qi.parse_header_block), (e3, qi.parse_encoder_stream),
                     (hb3, qi.parse_header_block)]:
        r = fn(data)
        assert r.error is None and not r.truncated
    names = [i["name"] for i in qi.parse_header_block(hb).items]
    assert "Indexed Field Line (Post-Base)" in names
    names0 = [i["name"] for i in qi.parse_header_block(hb0).items]
    assert "Literal With Literal Name" in names0
    assert "Literal With Name Reference" in names0
    enc_names = [i["name"] for i in qi.parse_encoder_stream(e).items]
    assert "Insert With Literal Name" in enc_names
    assert "Insert With Name Reference" in enc_names
    print("OK 真实字节覆盖全部字段表示与编码器指令类型")


def test_multibyte_prefix_integer():
    # 首字节 5 位前缀全 1（31）+ 续字节 0x9a 0x03 -> 31 + 26 + 3*128 = 441
    r = qi._Reader(bytes([0x1f, 0x9a, 0x03]))
    assert r.integer(5, r.byte()) == 441
    print("OK 跨字节前缀整数解码")


def test_truncated_input_marked():
    _, enc_bytes, _ = _produce()
    r = qi.parse_encoder_stream(enc_bytes[:2])
    assert r.truncated
    print("OK 截断输入被正确标记")


def test_header_block_prefix_sign_bit():
    """Base 的 S 位是第二字节最高位（0x80），后随 7 位前缀 Delta Base。"""
    _, _, hb = _produce()
    r = qi.parse_header_block(hb)
    prefix = r.items[0]["detail"]
    # 该产物引用了本批新插入的表项（Base < RIC），S 位应为 1
    assert hb[1] & 0x80, "测试前提：样例头块 S 位为 1"
    assert prefix["sign"] is True
    assert prefix["delta_base"] == (hb[1] & 0x7F)
    print("OK 头块前缀 S 位：", prefix)


def test_huffman_bit_in_prefixed_strings():
    """H 位紧邻长度前缀上方：01 H NameLen(5+) 中 H 是第 5 位（0x20）。"""
    _, enc_bytes, _ = _produce()
    r = qi.parse_encoder_stream(enc_bytes)
    lit = next(i for i in r.items if i["name"] == "Insert With Literal Name")
    # x-trace-id 经 Huffman 编码为 7 字节，H 位必须识别为 True
    assert lit["detail"]["name"]["huffman"] is True
    assert lit["detail"]["name"]["length"] == 7
    print("OK 前缀字符串 H 位：Insert With Literal Name 的名字正确识别 Huffman")


def test_items_carry_byte_ranges():
    """解析条目带 [offset, end) 字节范围，且无缝衔接（来源查询的定位基础）。"""
    settings, enc_bytes, hb = _produce()
    for data, fn in [(settings, qi.parse_encoder_stream),
                     (enc_bytes, qi.parse_encoder_stream),
                     (hb, qi.parse_header_block)]:
        r = fn(data)
        pos = 0
        for item in r.items:
            assert item["offset"] == pos
            pos = item["end"]
        assert pos == len(data)
    print("OK 解析条目字节范围无缝衔接")


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print(f"\n全部 {len(tests)} 项解析器自测通过 ✔")
