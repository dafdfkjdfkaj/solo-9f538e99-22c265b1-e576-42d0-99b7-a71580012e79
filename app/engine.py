"""QPACK 阻塞模拟引擎。

用 pylsqpack 的真实 Encoder/Decoder 产生并解析 QPACK 字节，模拟一个
逐拍（tick）推进的网络：

* 每个拍（tick）有统一的字节发送额度（budget），所有流共享该额度；
* 流之间采用固定的调度顺序（请求流按 ID 升序，然后编码器流、解码器流），
  每个流在本拍内最多把自己的待发队列发空或吃满剩余额度；
* 各流内部严格保序（字节片段按入队顺序发送）；
* 编码器指令流可以暂停 / 恢复，暂停期间其字节继续排队但不发送，
  因此引用了尚未到达的动态表项的请求流会被解码器阻塞（StreamBlocked）；
* 解码器产生的 Section Acknowledgement / Insert Count Increment 等反馈
  同样按真实字节进入解码器流，占用后续拍的额度，并送回编码器。
"""

from __future__ import annotations

from bisect import bisect_right
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import pylsqpack

from . import provenance
from . import qpack_inspect as qi

# 固定的动态表容量协商值。开场时通过 SETTINGS 向编码器通告，
# 编码器 apply_settings 返回的 Set Dynamic Table Capacity 指令走编码器流。
TABLE_CAPACITY = 4096

# 内部使用的单向流 ID（仅作展示标签，pylsqpack 不依赖其数值）。
ENCODER_STREAM_ID = 6  # HTTP/3: 0x2
DECODER_STREAM_ID = 10  # HTTP/3: 0x3（取偶数仅为内部排序方便）


class EngineError(Exception):
    """引擎层面的错误（非法参数、重复推进等）。"""


@dataclass
class Chunk:
    """一段在某条流上排队等待发送的 QPACK 字节。"""

    kind: str  # 'settings' | 'encoder_instr' | 'header_block' | 'decoder_fb'
    label: str
    data: bytes
    queued_tick: int
    ref_stream: int | None = None  # 该片段关联的请求流（如头块/对应指令）


@dataclass
class EncoderInstr:
    """编码器流上一条指令的档案（只增不减：表项淘汰后仍可回查原指令）。

    原始字节全局只存这一份；各头块的引用列表只存 instr_id。
    """

    instr_id: int
    name: str            # 指令名（来自 qpack_inspect 解析）
    start: int           # 在编码器流上的字节范围 [start, end)
    end: int
    queued_tick: int
    ref_stream: int | None
    creates_entry: bool  # Insert*/Duplicate 才会创建动态表项
    abs_index: int | None = None       # 创建的表项绝对索引（不创项则为 None）
    entry_name: str | None = None      # 表项内容（由探测解码器还原，展示用）
    entry_value: str | None = None
    entry_size: int | None = None      # name+value+32；None = 尺寸未知
    evicted_after_inserts: int | None = None  # 解码器完成该插入数时本表项已被淘汰
    data: bytes = b""                  # 原始指令字节（唯一一份，按 instr_id 共享）
    detail: dict = field(default_factory=dict)  # 解析细节（展示用）


@dataclass
class RequestStream:
    stream_id: int
    path: str
    headers: list[tuple[str, str]]
    # 编码产物
    header_block: bytes = b""
    encoder_bytes: bytes = b""
    # 接收侧累计
    recv_header: bytes = b""
    # 状态机: queued(头块未到齐) -> waiting(被动态表阻塞) -> delivered | error
    state: str = "queued"
    delivered_tick: int | None = None
    decoded_headers: list[tuple[str, str]] | None = None
    error: str | None = None
    created_tick: int | None = None
    # 各流实发字节统计（含头块在请求流上的字节）
    bytes_sent: int = 0
    # —— 表项来源快照（头块收齐当拍写入，之后查询只读不重算）——
    header_complete_tick: int | None = None
    decoder_inserts_at_complete: int | None = None  # 收齐时解码器已完成插入数
    hb_ric: int | None = None        # 还原后的 Required Insert Count
    hb_base: int | None = None       # 还原后的绝对 Base
    refs: list[dict[str, Any]] = field(default_factory=list)  # 动态表引用（含 instr_id）
    refs_static: int = 0             # 静态表引用条数
    refs_literal: int = 0            # 字面量字段条数
    refs_error: str | None = None    # 还原失败原因（如无法解析）

    def to_dict(self) -> dict[str, Any]:
        return {
            "stream_id": self.stream_id,
            "path": self.path,
            "headers": self.headers,
            "header_block_hex": self.header_block.hex(),
            "encoder_bytes_hex": self.encoder_bytes.hex(),
            "state": self.state,
            "delivered_tick": self.delivered_tick,
            "decoded_headers": self.decoded_headers,
            "error": self.error,
            "created_tick": self.created_tick,
            "bytes_sent": self.bytes_sent,
            "recv_header_len": len(self.recv_header),
            "header_block_len": len(self.header_block),
            "header_complete_tick": self.header_complete_tick,
            "dynamic_refs": len(self.refs),
            "refs_error": self.refs_error,
        }


@dataclass
class SimState:
    max_blocked: int
    budget: int
    tick: int = 0
    encoder_paused: bool = False
    encoder: Any = None
    decoder: Any = None
    # stream_id -> RequestStream
    streams: dict[int, RequestStream] = field(default_factory=dict)
    # 每条流的待发 Chunk 队列（请求流 id / ENCODER_STREAM_ID / DECODER_STREAM_ID）
    pending: dict[int, list[Chunk]] = field(default_factory=dict)
    # 已被解码器标记阻塞、等待表项的流 id
    blocked: set[int] = field(default_factory=set)
    next_stream_id: int = 0
    # 逐拍历史
    history: list[dict[str, Any]] = field(default_factory=list)
    event_log: list[dict[str, Any]] = field(default_factory=list)
    # 统计
    total_bytes_sent: int = 0
    settings_sent: bool = False
    # —— 表项来源查询（provenance）所需的流级账本 ——
    encoder_stream_total: int = 0   # 已排入编码器流的总字节数
    encoder_recv_bytes: int = 0     # 解码器已收到的编码器流字节数（实时）
    encoder_recv_by_tick: list[int] = field(default_factory=list)  # 每拍末累计
    instructions: list[EncoderInstr] = field(default_factory=list)  # 只增不减
    insert_ids: list[int] = field(default_factory=list)  # abs_index -> instr_id
    insert_end_positions: list[int] = field(default_factory=list)  # 插入指令 end，升序
    eviction_exact: bool = True     # 淘汰模型是否仍精确（探测失败则降级）
    _table_model: deque = field(default_factory=deque)  # (abs_index, size) 在表项
    _table_model_size: int = 0
    _table_model_capacity: int = TABLE_CAPACITY
    # 探测解码器：按编码器侧顺序离线重放指令流，只为还原新表项的名字/值
    # （线上字节是 Huffman 编码的，展示解析器不做解压，尺寸必须精确）
    _sizing_decoder: Any = None
    _sizing_stream: int = 0  # 探测用的虚拟请求流 id

    def log_event(self, kind: str, message: str) -> None:
        self.event_log.append({"tick": self.tick, "kind": kind, "message": message})

    # ---- 序列化（去掉 pylsqpack 对象）----
    def to_dict(self) -> dict[str, Any]:
        return {
            "max_blocked": self.max_blocked,
            "budget": self.budget,
            "tick": self.tick,
            "encoder_paused": self.encoder_paused,
            "streams": [s.to_dict() for s in sorted(self.streams.values(), key=lambda x: x.stream_id)],
            "blocked": sorted(self.blocked),
            "next_stream_id": self.next_stream_id,
            "history": self.history,
            "event_log": self.event_log[-200:],
            "total_bytes_sent": self.total_bytes_sent,
            "settings_sent": self.settings_sent,
            "encoder_stream_total": self.encoder_stream_total,
            "encoder_recv_bytes": self.encoder_recv_bytes,
            "instruction_count": len(self.instructions),
            "pending": {
                str(sid): [
                    {"kind": c.kind, "label": c.label, "queued_tick": c.queued_tick,
                     "ref_stream": c.ref_stream, "len": len(c.data),
                     "hex_preview": c.data[:24].hex()}
                    for c in chunks
                ]
                for sid, chunks in sorted(self.pending.items())
                if chunks
            },
        }


def create_session(max_blocked: int, budget: int) -> SimState:
    """开场：设置阻塞流上限与每拍字节额度，完成 QPACK 能力协商。"""
    if not isinstance(max_blocked, int) or max_blocked < 0 or max_blocked > 65535:
        raise EngineError("max_blocked 必须是 0..65535 的整数")
    if not isinstance(budget, int) or budget <= 0:
        raise EngineError("budget 必须是正整数")

    encoder = pylsqpack.Encoder()
    decoder = pylsqpack.Decoder(TABLE_CAPACITY, max_blocked)

    state = SimState(max_blocked=max_blocked, budget=budget, encoder=encoder, decoder=decoder)
    state._sizing_decoder = pylsqpack.Decoder(TABLE_CAPACITY, max_blocked)

    # SETTINGS 通告动态表容量/阻塞上限 -> 编码器产出 Set Dynamic Table Capacity
    settings_bytes = encoder.apply_settings(TABLE_CAPACITY, max_blocked)
    # 解码器侧本地同样知晓该协商参数（构造时已传入），无需线上字节。
    _register_encoder_chunk(state, settings_bytes, ref_stream=None)
    state.pending.setdefault(ENCODER_STREAM_ID, []).append(
        Chunk("settings", "Set Dynamic Table Capacity (SETTINGS 协商)",
              settings_bytes, queued_tick=0)
    )
    state.log_event("init", f"开场：max_blocked={max_blocked}，每拍额度={budget}B，"
                            f"动态表容量={TABLE_CAPACITY}B")
    return state


def _log(state: SimState, kind: str, message: str) -> None:
    state.log_event(kind, message)


def _encode_headers(raw_headers: list[tuple[str, str]]) -> list[tuple[bytes, bytes]]:
    encoded: list[tuple[bytes, bytes]] = []
    for name, value in raw_headers:
        if not isinstance(name, str) or not name:
            raise EngineError("头字段名必须是非空字符串")
        if not isinstance(value, str):
            raise EngineError("头字段值必须是字符串")
        encoded.append((name.encode("utf-8"), value.encode("utf-8")))
    return encoded


# ---- 编码器指令档案（表项来源查询的基础数据，只增不减）----

def _register_encoder_chunk(state: SimState, data: bytes,
                            ref_stream: int | None) -> None:
    """把一段即将排入编码器流的字节切分成指令档案。

    字节范围是相对编码器流起点的绝对偏移；pylsqpack 只产出完整指令，
    若解析异常则整段记为一条未知指令并让淘汰模型降级为不精确。
    """
    base = state.encoder_stream_total
    # 探测解码器按编码器侧顺序离线重放（含 Set Capacity），供表项尺寸探测
    state._sizing_decoder.feed_encoder(data)
    parsed = qi.parse_encoder_stream(data)
    covered = parsed.items and not parsed.error and not parsed.truncated \
        and parsed.items[-1]["end"] == len(data)
    if not covered:
        state.instructions.append(EncoderInstr(
            instr_id=len(state.instructions), name="未解析指令段",
            start=base, end=base + len(data), queued_tick=state.tick,
            ref_stream=ref_stream, creates_entry=False, data=data,
            detail={"parse_error": parsed.error, "truncated": parsed.truncated}))
        state.eviction_exact = False
    else:
        for item in parsed.items:
            _register_instruction(state, base + item["offset"], base + item["end"],
                                  item, data[item["offset"]:item["end"]], ref_stream)
    state.encoder_stream_total += len(data)


def _register_instruction(state: SimState, start: int, end: int,
                          item: dict, raw: bytes, ref_stream: int | None) -> None:
    name = item["name"]
    detail = item["detail"]
    creates = name.startswith("Insert") or name == "Duplicate"
    instr = EncoderInstr(
        instr_id=len(state.instructions), name=name, start=start, end=end,
        queued_tick=state.tick, ref_stream=ref_stream, creates_entry=creates,
        data=raw, detail=detail)
    if name == "Set Dynamic Table Capacity" and detail.get("capacity") is not None:
        if detail["capacity"] != state._table_model_capacity:
            # 运行中改容量超出当前淘汰模型（本模拟台不会发生）
            state.eviction_exact = False
    if creates:
        instr.abs_index = len(state.insert_ids)
        _probe_entry(state, instr)
        state.insert_ids.append(instr.instr_id)
        state.insert_end_positions.append(end)
        state.instructions.append(instr)
        _model_insert(state, instr)
    else:
        state.instructions.append(instr)


def _probe_block(ric: int) -> bytes:
    """构造探测头块：RIC=ric、Base=RIC（S=0,Delta=0）、Indexed 动态表相对 0，
    即引用绝对索引 ric-1 —— 正好是刚插入的那条表项。"""
    enc = (ric % (2 * provenance.max_entries(TABLE_CAPACITY))) + 1
    if enc < 255:  # 8 位前缀 varint
        first = bytes([enc])
    else:
        rest = enc - 255
        out = bytearray([255])
        while rest >= 128:
            out.append((rest & 0x7F) | 0x80)
            rest >>= 7
        out.append(rest)
        first = bytes(out)
    return first + b"\x00\x80"


def _probe_entry(state: SimState, instr: EncoderInstr) -> None:
    """用探测解码器还原新表项的名字/值（精确尺寸 = 名长+值长+32）。

    探测失败不阻断模拟：淘汰模型降级为不精确，界面淘汰列显示“未知”。
    """
    try:
        _, headers = state._sizing_decoder.feed_header(
            state._sizing_stream, _probe_block(instr.abs_index + 1))
        state._sizing_stream += 4
        name, value = headers[0]
        instr.entry_name = name.decode("utf-8", "replace")
        instr.entry_value = value.decode("utf-8", "replace")
        instr.entry_size = len(name) + len(value) + provenance.ENTRY_OVERHEAD
    except Exception as exc:  # pragma: no cover - pylsqpack 自产字节不应失败
        state.eviction_exact = False
        _log(state, "error", f"表项尺寸探测失败（指令 #{instr.instr_id}）：{exc}")


def _model_insert(state: SimState, instr: EncoderInstr) -> None:
    """动态表淘汰模型：按编码器侧的完整插入序列推演 FIFO 淘汰。

    查询时用“到所选拍末解码器已完成的插入数”对照 evicted_after_inserts，
    即可回答该拍时表项是否已被淘汰；表项淘汰不影响指令档案留存。
    """
    if not state.eviction_exact:
        return
    if instr.entry_size is None:
        state.eviction_exact = False
        return
    state._table_model.append((instr.abs_index, instr.entry_size))
    state._table_model_size += instr.entry_size
    while state._table_model_size > state._table_model_capacity and state._table_model:
        old_abs, old_size = state._table_model.popleft()
        state._table_model_size -= old_size
        old = state.instructions[state.insert_ids[old_abs]]
        old.evicted_after_inserts = instr.abs_index + 1


def add_request(
    state: SimState,
    path: str,
    extra_headers: list[tuple[str, str]] | None = None,
    method: str = "GET",
) -> int:
    """在两拍之间加入一个请求头块，立即用 pylsqpack 真实编码并入队。"""
    if not path.startswith("/"):
        raise EngineError("path 必须以 / 开头")

    raw = [(":method", method), (":scheme", "https"), (":authority", "example.com"),
           (":path", path)]
    if extra_headers:
        raw.extend(extra_headers)
    headers = _encode_headers(raw)

    stream_id = state.next_stream_id
    state.next_stream_id += 4  # 客户端发起的双向流在 HTTP/3 中为偶数 id

    try:
        encoder_bytes, header_block = state.encoder.encode(stream_id, headers)
    except Exception as exc:  # pragma: no cover - pylsqpack 内部错误兜底
        raise EngineError(f"编码器失败: {exc}") from exc

    req = RequestStream(
        stream_id=stream_id,
        path=path,
        headers=[(n, v) for n, v in raw],
        header_block=header_block,
        encoder_bytes=encoder_bytes,
        created_tick=state.tick,
    )
    state.streams[stream_id] = req

    # 编码器指令先入队、头块后入队：真实实现里编码器也是先吐指令再吐头块，
    # 且二者在不同流上，调度顺序由调度器决定；同一请求的两段字节都带 ref_stream。
    if encoder_bytes:
        _register_encoder_chunk(state, encoder_bytes, ref_stream=stream_id)
        state.pending.setdefault(ENCODER_STREAM_ID, []).append(
            Chunk("encoder_instr", f"编码器指令（流 {stream_id} {path}）",
                  encoder_bytes, queued_tick=state.tick, ref_stream=stream_id)
        )
    state.pending.setdefault(stream_id, []).append(
        Chunk("header_block", f"请求头块（流 {stream_id} {path}）",
              header_block, queued_tick=state.tick, ref_stream=stream_id)
    )
    _log(state, "request",
         f"流 {stream_id} 加入请求 {path}：头块 {len(header_block)}B"
         + (f"，编码器指令 {len(encoder_bytes)}B" if encoder_bytes else "（无动态表插入）"))
    return stream_id


def set_encoder_paused(state: SimState, paused: bool) -> None:
    if state.encoder_paused == paused:
        return
    state.encoder_paused = paused
    _log(state, "pause" if paused else "resume",
         "编码器指令流已" + ("暂停（指令继续排队，不发送）" if paused else "恢复"))


def set_budget(state: SimState, budget: int) -> None:
    if not isinstance(budget, int) or budget <= 0:
        raise EngineError("budget 必须是正整数")
    state.budget = budget
    _log(state, "budget", f"每拍额度调整为 {budget}B")


def _stream_order(state: SimState) -> list[int]:
    """固定调度顺序：请求流按 ID 升序，编码器流次之，解码器反馈流最后。"""
    ids = sorted(state.pending.keys())
    return [sid for sid in ids if state.pending.get(sid)]


def _send_available(state: SimState, sid: int, remaining: int,
                    sent_log: list[dict[str, Any]]) -> int:
    """从某条流的待发队列中按序发送，返回本流占用的字节数。"""
    if sid == ENCODER_STREAM_ID and state.encoder_paused:
        return 0
    used = 0
    queue = state.pending[sid]
    while queue and used < remaining:
        chunk = queue[0]
        take = min(len(chunk.data), remaining - used)
        wire = chunk.data[:take]
        chunk.data = chunk.data[take:]
        used += take

        tag = _stream_tag(sid)
        sent_log.append({"stream": tag, "stream_id": sid, "kind": chunk.kind,
                         "bytes": take, "label": chunk.label,
                         "ref_stream": chunk.ref_stream})

        # 接收侧处理
        if sid == ENCODER_STREAM_ID:
            # 编码器流允许指令分段到达，pylsqpack 内部缓存不完整指令。
            unblocked = state.decoder.feed_encoder(wire)
            state.encoder_recv_bytes += take
            for rid in unblocked:
                state.blocked.discard(rid)
                _drain_resumed(state, rid)
        elif sid == DECODER_STREAM_ID:
            state.encoder.feed_decoder(wire)
        else:
            req = state.streams[sid]
            req.recv_header += wire
            req.bytes_sent += take
            if len(req.recv_header) >= len(req.header_block):
                _snapshot_header_refs(state, req)
                _try_decode(state, req)

        if not chunk.data:
            queue.pop(0)
            if chunk.kind == "settings":
                state.settings_sent = True
    return used


def _stream_tag(sid: int) -> str:
    if sid == ENCODER_STREAM_ID:
        return "encoder"
    if sid == DECODER_STREAM_ID:
        return "decoder"
    return f"request/{sid}"


def _snapshot_header_refs(state: SimState, req: RequestStream) -> None:
    """头块收齐当拍：快照解码器已完成插入数，并还原动态表引用的绝对索引。

    快照后查询只读结果，不重放旧拍；引用列表只存 instr_id，
    指令字节在全局指令表里只存一份。
    """
    if req.header_complete_tick is not None:
        return
    req.header_complete_tick = state.tick
    req.decoder_inserts_at_complete = bisect_right(state.insert_end_positions,
                                                   state.encoder_recv_bytes)
    try:
        info = provenance.extract_refs(
            req.header_block, req.decoder_inserts_at_complete,
            provenance.max_entries(TABLE_CAPACITY))
    except provenance.ProvenanceError as exc:
        req.refs_error = str(exc)
        _log(state, "error", f"流 {req.stream_id} 表项引用还原失败：{exc}")
        return
    req.hb_ric = info["ric"]
    req.hb_base = info["base"]
    req.refs_static = info["static_refs"]
    req.refs_literal = info["literal_fields"]
    refs = []
    for r in info["refs"]:
        abs_index = r["abs_index"]
        # 被引用的指令必然已随编码入队（编码器先产指令后产头块），防御性判空
        instr_id = state.insert_ids[abs_index] if abs_index < len(state.insert_ids) else None
        refs.append({**r, "instr_id": instr_id})
    req.refs = refs


def _try_decode(state: SimState, req: RequestStream) -> None:
    """头块到齐后尝试解码；缺表项则进入 waiting，表项到齐后由恢复路径交付。"""
    if req.state in ("delivered", "error"):
        return
    try:
        feedback, headers = state.decoder.feed_header(req.stream_id, req.recv_header)
    except pylsqpack.StreamBlocked:
        if req.state != "waiting":
            req.state = "waiting"
            state.blocked.add(req.stream_id)
            _log(state, "blocked",
                 f"流 {req.stream_id}（{req.path}）头块已到齐但缺少动态表项，等待编码器指令")
        return
    except (pylsqpack.DecoderStreamError, pylsqpack.DecompressionFailed,
            pylsqpack.FieldSectionTooLarge) as exc:
        req.state = "error"
        req.error = f"{type(exc).__name__}: {exc}"
        _log(state, "error", f"流 {req.stream_id} 解码失败：{req.error}")
        return

    _deliver(state, req, feedback, headers)


def _drain_resumed(state: SimState, stream_id: int) -> None:
    """编码器指令补齐后，恢复此前被阻塞的流并交付（每条流只交付一次）。"""
    req = state.streams.get(stream_id)
    if req is None or req.state in ("delivered", "error"):
        return
    try:
        feedback, headers = state.decoder.resume_header(stream_id)
    except pylsqpack.StreamBlocked:
        # 指令只到了一部分，继续等待。
        state.blocked.add(stream_id)
        return
    except (pylsqpack.DecoderStreamError, pylsqpack.DecompressionFailed,
            pylsqpack.FieldSectionTooLarge) as exc:
        req.state = "error"
        req.error = f"{type(exc).__name__}: {exc}"
        _log(state, "error", f"流 {stream_id} 恢复解码失败：{req.error}")
        return
    _deliver(state, req, feedback, headers)


def _deliver(state: SimState, req: RequestStream, feedback: bytes,
             headers: list[tuple[bytes, bytes]]) -> None:
    req.state = "delivered"
    req.delivered_tick = state.tick
    req.decoded_headers = [(n.decode("utf-8", "replace"), v.decode("utf-8", "replace"))
                           for n, v in headers]
    state.blocked.discard(req.stream_id)
    _log(state, "deliver",
         f"流 {req.stream_id}（{req.path}）在第 {state.tick} 拍交付，"
         f"共 {len(headers)} 个头字段")
    if feedback:
        state.pending.setdefault(DECODER_STREAM_ID, []).append(
            Chunk("decoder_fb", f"解码器反馈（流 {req.stream_id}）",
                  feedback, queued_tick=state.tick, ref_stream=req.stream_id)
        )
        _log(state, "feedback",
             f"解码器为流 {req.stream_id} 产生反馈 {len(feedback)}B，排入解码器流")


def advance_tick(state: SimState) -> dict[str, Any]:
    """推进一拍：在共享额度内按固定流顺序发送真实 QPACK 字节。"""
    remaining = state.budget
    sent_log: list[dict[str, Any]] = []

    # 多轮扫描：头部到齐触发的反馈可能在同拍内新入队，
    # 但反馈流排在最后，循环可保证同拍新产生的字节也参与调度（额度允许时）。
    while remaining > 0:
        order = _stream_order(state)
        if not order:
            break
        progress = False
        for sid in order:
            if remaining <= 0:
                break
            used = _send_available(state, sid, remaining, sent_log)
            if used:
                remaining -= used
                progress = True
        if not progress:
            # 剩余可调度的只有暂停中的编码器流。
            break

    sent_total = state.budget - remaining
    state.total_bytes_sent += sent_total

    per_stream: dict[str, int] = {}
    for item in sent_log:
        per_stream[item["stream"]] = per_stream.get(item["stream"], 0) + item["bytes"]

    delivered_this_tick = sorted(
        s.stream_id for s in state.streams.values() if s.delivered_tick == state.tick
    )
    record = {
        "tick": state.tick,
        "budget": state.budget,
        "bytes_sent": sent_total,
        "per_stream": per_stream,
        "detail": sent_log,
        "delivered": delivered_this_tick,
        "blocked_now": sorted(state.blocked),
        "encoder_paused": state.encoder_paused,
    }
    state.history.append(record)
    # 每拍末快照：编码器流累计已收字节（表项来源查询按拍取数用）
    state.encoder_recv_by_tick.append(state.encoder_recv_bytes)
    state.tick += 1
    return record
