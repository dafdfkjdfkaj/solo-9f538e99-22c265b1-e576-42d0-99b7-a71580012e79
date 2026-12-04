"""头块表项来源查询：回答“这个头块还在等哪段编码器指令”。

工作方式（与 engine 配合）：

* 头块收齐的那一刻，引擎快照解码器已完成的插入数，并用本模块把块内
  动态表引用还原成**绝对索引**（RFC 9204 §4.5.1：先按回绕算法还原
  Required Insert Count，再算 Base，最后换算相对/Post-Base 索引）；
* 每条编码器指令在引擎里只有**一份**档案（含原始字节与流上字节范围），
  多个头块引用同一条指令时共用这一份（按 instr_id 引用）；
* 指令日志只增不减：表项后来被汰换出动态表，创建它的指令仍然可查；
* 查询只读快照与预建索引（每拍末编码器流累计字节、指令表、该请求的
  引用列表），不重放旧拍、不扫描其他请求；模拟继续推进也不影响
  按所选拍取数的结果。
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from typing import Any

from . import qpack_inspect as qi

# RFC 9204 §3.2.1：动态表项尺寸 = 名字字节数 + 值字节数 + 32
ENTRY_OVERHEAD = 32


class ProvenanceError(Exception):
    """来源查询层面的错误（头块未收齐、所选拍非法、字节无法还原等）。"""


def max_entries(table_capacity: int) -> int:
    """RFC 9204 §4.5.1.1：MaxEntries = floor(MaxTableCapacity / 32)。"""
    return table_capacity // ENTRY_OVERHEAD


def unwrap_required_insert_count(enc_ric: int, total_inserts: int,
                                 max_ent: int) -> int:
    """RFC 9204 §4.5.1.1：由线上编码值还原 Required Insert Count。

    total_inserts 是解码侧已完成的插入数；编码按 mod (2*MaxEntries) 回绕，
    还原后仍指向插入序列中的原始位置（即原表项的绝对索引上界）。
    """
    if enc_ric == 0:
        return 0
    full_range = 2 * max_ent
    if enc_ric > full_range:
        raise ProvenanceError(
            f"EncodedInsertCount {enc_ric} 超过 FullRange {full_range}")
    max_value = total_inserts + max_ent
    max_wrapped = (max_value // full_range) * full_range
    ric = max_wrapped + enc_ric - 1
    if ric > max_value:
        if ric <= full_range:
            raise ProvenanceError(
                f"无法还原 RIC：编码值 {enc_ric} 与已完成插入数 {total_inserts} 矛盾")
        ric -= full_range
    if ric == 0:
        raise ProvenanceError("还原后的 Required Insert Count 为 0（编码值非法）")
    return ric


def decode_base(ric: int, sign: bool, delta_base: int) -> int:
    """RFC 9204 §4.5.1.2：由 S 位与 Delta Base 还原绝对 Base。"""
    return ric - delta_base - 1 if sign else ric + delta_base


def extract_refs(header_block: bytes, decoder_insert_count: int,
                 max_ent: int) -> dict[str, Any]:
    """把已收齐头块里的动态表引用还原成绝对索引。

    decoder_insert_count：头块收齐时解码器已完成的插入数（引擎快照值）。
    返回 {"ric", "base", "refs", "static_refs", "literal_fields"}；
    refs 元素：{"offset", "end", "field", "rel_index", "post_base", "abs_index"}。
    """
    parsed = qi.parse_header_block(header_block)
    if not parsed.items:
        raise ProvenanceError("头块为空或缺少前缀，无法还原表项引用")
    if parsed.error:
        raise ProvenanceError(f"头块解析失败：{parsed.error}")
    if parsed.truncated:
        raise ProvenanceError("头块字节不完整（解析被截断）")

    prefix = parsed.items[0]["detail"]
    enc_ric = prefix["required_insert_count"]
    ric = unwrap_required_insert_count(enc_ric, decoder_insert_count, max_ent)
    base = decode_base(ric, prefix["sign"], prefix["delta_base"])

    refs: list[dict[str, Any]] = []
    static_refs = 0
    literal_fields = 0
    for item in parsed.items[1:]:
        detail = item["detail"]
        table = detail.get("table")
        if table == "动态表":
            post_base = "Post-Base" in item["name"]
            idx = detail["index"]
            abs_index = base + idx if post_base else base - 1 - idx
            if abs_index < 0:
                raise ProvenanceError(
                    f"{item['name']} 还原出非法绝对索引 {abs_index}"
                    f"（Base={base}, 索引={idx}）")
            refs.append({"offset": item["offset"], "end": item["end"],
                         "field": item["name"], "rel_index": idx,
                         "post_base": post_base, "abs_index": abs_index})
        elif table == "静态表":
            static_refs += 1
        else:
            literal_fields += 1
    return {"ric": ric, "base": base, "refs": refs,
            "static_refs": static_refs, "literal_fields": literal_fields}


def inserts_done_at(state, tick: int) -> int:
    """到 tick 拍末解码器已完成的插入数（已收齐的插入指令条数）。"""
    return bisect_right(state.insert_end_positions,
                        state.encoder_recv_by_tick[tick])


def instruction_complete_tick(state, instr) -> int | None:
    """指令在编码器流上收齐的拍（第一条累计字节数覆盖指令末尾的拍）。"""
    i = bisect_left(state.encoder_recv_by_tick, instr.end)
    return i if i < len(state.encoder_recv_by_tick) else None


def _instruction_view(state, instr, recv: int, inserts_done: int) -> dict[str, Any]:
    """一条指令按所选拍取数的视图；原始字节全表只此一份。"""
    size = instr.end - instr.start
    got = min(max(recv - instr.start, 0), size)
    complete = got >= size
    view: dict[str, Any] = {
        "instr_id": instr.instr_id,
        "name": instr.name,
        "byte_range": [instr.start, instr.end],
        "length": size,
        "queued_tick": instr.queued_tick,
        "ref_stream": instr.ref_stream,
        "abs_index": instr.abs_index,
        "entry_name": instr.entry_name,
        "entry_value": instr.entry_value,
        "entry_size": instr.entry_size,
        "received_by_tick": got,
        "complete": complete,
        # 规则：按所选拍未收齐就只标“未入表”，不展示未来的收齐拍
        "complete_tick": instruction_complete_tick(state, instr) if complete else None,
        "status": "已入表" if complete else "未入表",
        "hex": instr.data.hex(),
        "detail": instr.detail,
        "evicted": None,
    }
    if instr.creates_entry and complete:
        if (instr.evicted_after_inserts is not None
                and inserts_done >= instr.evicted_after_inserts):
            view["evicted"] = True
        elif state.eviction_exact:
            view["evicted"] = False
        # 否则尺寸模型已降级（探测解码器意外失败），保持 None = 未知
    return view


def build_view(state, stream_id: int, tick: int) -> dict[str, Any]:
    """按所选拍组装某请求流的表项来源视图。

    只访问：该请求的预计算引用列表、全局指令表、每拍末累计字节数组，
    不重放旧拍、不扫描其他请求；模拟继续推进不影响本结果。
    """
    req = state.streams.get(stream_id)
    if req is None:
        raise ProvenanceError(f"流 {stream_id} 不存在")
    if req.header_complete_tick is None:
        raise ProvenanceError(
            f"流 {stream_id}（{req.path}）的头块尚未收齐，暂无表项来源可查")
    last_done = state.tick - 1
    if tick < req.header_complete_tick:
        raise ProvenanceError(
            f"所选拍 {tick} 早于头块收齐拍 {req.header_complete_tick}")
    if tick > last_done:
        raise ProvenanceError(f"拍 {tick} 尚未结束（最新已结束拍为 {last_done}）")

    recv = state.encoder_recv_by_tick[tick]
    inserts_done = inserts_done_at(state, tick)

    refs_out: list[dict[str, Any]] = []
    instr_map: dict[int, dict[str, Any]] = {}
    for ref in req.refs:
        entry = {"offset": ref["offset"], "end": ref["end"], "field": ref["field"],
                 "rel_index": ref["rel_index"], "post_base": ref["post_base"],
                 "abs_index": ref["abs_index"], "instr_id": ref["instr_id"]}
        if ref["instr_id"] is None:
            entry["status"] = "指令记录缺失"
        else:
            iid = ref["instr_id"]
            if iid not in instr_map:  # 多字段/多头块引用同一条指令时共用一份
                instr_map[iid] = _instruction_view(
                    state, state.instructions[iid], recv, inserts_done)
            entry["status"] = instr_map[iid]["status"]
        refs_out.append(entry)

    return {
        "stream_id": stream_id,
        "path": req.path,
        "stream_state": req.state,
        "header_complete_tick": req.header_complete_tick,
        "selected_tick": tick,
        "latest_done_tick": last_done,
        "decoder_inserts_at_complete": req.decoder_inserts_at_complete,
        "required_insert_count": req.hb_ric,
        "base": req.hb_base,
        "encoder_recv_by_tick": recv,
        "encoder_stream_total": state.encoder_stream_total,
        "inserts_done_by_tick": inserts_done,
        "refs": refs_out,
        "instructions": {str(k): v for k, v in sorted(instr_map.items())},
        "static_refs": req.refs_static,
        "literal_fields": req.refs_literal,
        "refs_error": req.refs_error,
        "eviction_exact": state.eviction_exact,
    }
