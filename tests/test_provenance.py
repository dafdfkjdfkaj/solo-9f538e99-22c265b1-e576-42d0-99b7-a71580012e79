"""表项来源查询自测：绝对索引还原、指令跨拍、旧头块回查、淘汰后可查、字节共享。

直接运行：python3 tests/test_provenance.py
或用 pytest：pytest tests/
"""

from app import engine
from app import provenance
from app import qpack_inspect as qi
from app.provenance import (ProvenanceError, build_view, extract_refs,
                            max_entries, unwrap_required_insert_count)

ME = max_entries(engine.TABLE_CAPACITY)  # 4096/32 = 128，FullRange = 256


def _drain(state, limit=3000):
    n = 0
    while any(state.pending.values()):
        engine.advance_tick(state)
        n += 1
        assert n < limit, "推进过多拍仍未清空"


def _tick_until_complete(state, sid, limit=200):
    for _ in range(limit):
        if state.streams[sid].header_complete_tick is not None:
            return state.streams[sid].header_complete_tick
        engine.advance_tick(state)
    raise AssertionError(f"流 {sid} 头块迟迟未收齐")


def test_unwrap_required_insert_count():
    """RFC 9204 §4.5.1.1 回绕还原：含 RFC 原文例子与多轮回绕。"""
    # 无回绕：小插入数
    assert unwrap_required_insert_count(3, 2, ME) == 2
    assert unwrap_required_insert_count(0, 5, ME) == 0
    # RFC 9204 §4.5.1.1 原文例子：表 100B（MaxEntries=3），已收 10 次插入，
    # 编码值 4 -> ReqInsertCount = 9
    assert unwrap_required_insert_count(4, 10, 3) == 9
    # 一轮回绕：真实 RIC=300 -> 线上值 300%256+1=45；解码器已收 300 -> 还原 300
    assert unwrap_required_insert_count(300 % 256 + 1, 300, ME) == 300
    # 解码器暂时落后（头块被阻塞）：已收 290 也能还原 300
    assert unwrap_required_insert_count(300 % 256 + 1, 290, ME) == 300
    # 两轮回绕：RIC=600 -> 线上 600%256+1=89
    assert unwrap_required_insert_count(600 % 256 + 1, 600, ME) == 600
    # 边界：RIC 恰好等于 FullRange
    assert unwrap_required_insert_count(256 % 256 + 1, 256, ME) == 256
    print("OK RIC 回绕还原：RFC 例子 + 一/两轮回绕 + 阻塞落后场景")


def test_extract_refs_on_real_header_block():
    """真实头块：相对/Post-Base 索引都还原到正确的绝对索引。"""
    state = engine.create_session(max_blocked=2, budget=24)
    warm = [("x-trace-id", "trace-block-demo-aaaa-1111")]
    engine.add_request(state, "/warmup-1", warm)
    sid2 = engine.add_request(state, "/warmup-2", warm)
    req2 = state.streams[sid2]
    # warmup-2 的头块用 Post-Base 引用自己刚产生的两条插入（abs 0、1）
    info = extract_refs(req2.header_block, 0, ME)
    assert info["ric"] == 2 and info["base"] == 0
    assert sorted(r["abs_index"] for r in info["refs"]) == [0, 1]
    assert all(r["post_base"] for r in info["refs"])
    print("OK 真实头块还原：RIC=2 Base=0，Post-Base 引用 -> abs 0/1")


def test_blocked_stream_view_and_recovery():
    """核心场景：阻塞中查到缺哪段指令；恢复后查到收齐拍；旧拍回查不变。"""
    state = engine.create_session(max_blocked=2, budget=24)
    warm = [("x-trace-id", "trace-block-demo-aaaa-1111")]
    engine.add_request(state, "/warmup-1", warm)
    engine.add_request(state, "/warmup-2", warm)
    engine.set_encoder_paused(state, True)
    blocked = engine.add_request(state, "/blocked-a", warm)
    engine.add_request(state, "/independent")
    tc = _tick_until_complete(state, blocked)

    req = state.streams[blocked]
    assert req.state == "waiting"
    assert req.decoder_inserts_at_complete == 0  # 暂停中解码器没收到任何指令
    assert req.hb_ric == 2 and req.hb_base == 2
    assert sorted(r["abs_index"] for r in req.refs) == [0, 1]

    # 收齐当拍：两条指令都未入表，已收 0B（编码器流暂停）
    view = build_view(state, blocked, tc)
    assert view["encoder_recv_by_tick"] == 0
    for ins in view["instructions"].values():
        assert ins["status"] == "未入表" and not ins["complete"]
        assert ins["received_by_tick"] == 0 and ins["complete_tick"] is None

    # 恢复编码器流并跑完：指令到齐，查到收齐拍；流交付
    engine.set_encoder_paused(state, False)
    _drain(state)
    assert req.state == "delivered"
    view2 = build_view(state, blocked, state.tick - 1)
    got = {ins["abs_index"]: ins for ins in view2["instructions"].values()}
    assert got[0]["status"] == "已入表" and got[0]["complete_tick"] is not None
    assert got[1]["status"] == "已入表" and got[1]["complete_tick"] is not None
    # 收齐拍与实际逐拍账本一致
    for ins in got.values():
        t = ins["complete_tick"]
        assert state.encoder_recv_by_tick[t] >= ins["byte_range"][1]
        if t > 0:
            assert state.encoder_recv_by_tick[t - 1] < ins["byte_range"][1]
    # 表项内容经探测解码器还原（展示用）
    assert got[0]["entry_name"] == ":authority"
    assert got[1]["entry_name"] == "x-trace-id"

    # 模拟已推进，旧拍回查结果仍按所选拍取数
    view_old = build_view(state, blocked, tc)
    assert all(not ins["complete"] for ins in view_old["instructions"].values())
    print(f"OK 阻塞场景：拍{tc}查为未入表；恢复后指令#1/#2 分别在拍"
          f"{got[0]['complete_tick']}/{got[1]['complete_tick']}收齐；旧拍回查不变")


def test_instruction_spanning_ticks():
    """指令跨拍：小额度下指令分片到达，中间拍显示部分字节、标未入表。"""
    state = engine.create_session(max_blocked=2, budget=8)
    warm = [("x-trace-id", "trace-span-demo-0001-0002")]
    engine.add_request(state, "/w1", warm)
    w2 = engine.add_request(state, "/w2", warm)
    tc = _tick_until_complete(state, w2)

    partial = None
    complete_later = None
    for _ in range(120):
        engine.advance_tick(state)
        t = state.tick - 1
        if t < tc:
            continue
        view = build_view(state, w2, t)
        for ins in view["instructions"].values():
            if 0 < ins["received_by_tick"] < ins["length"]:
                # 部分到达：标未入表，且字节数与逐拍账本严格一致
                s, e = ins["byte_range"]
                expect = min(max(state.encoder_recv_by_tick[t] - s, 0), e - s)
                assert ins["received_by_tick"] == expect
                assert ins["status"] == "未入表" and ins["complete_tick"] is None
                partial = (t, ins["instr_id"], ins["received_by_tick"], ins["length"])
            if ins["complete"] and ins["complete_tick"] is not None:
                complete_later = ins
        if partial and state.streams[w2].state == "delivered":
            break
    assert partial, "budget=8 下应观察到指令跨拍（部分到达）"
    assert complete_later is not None
    print(f"OK 指令跨拍：拍{partial[0]}指令#{partial[1]}仅到 "
          f"{partial[2]}/{partial[3]}B 标未入表，后续拍收齐")


def test_back_query_old_header_block():
    """旧头块回查：推进很多拍后，按各所选拍取数互不干扰，且查询不改状态。"""
    state = engine.create_session(max_blocked=2, budget=24)
    warm = [("x-trace-id", "trace-back-query-xyz")]
    engine.add_request(state, "/w1", warm)
    w2 = engine.add_request(state, "/w2", warm)
    tc = _tick_until_complete(state, w2)
    _drain(state)
    # 继续制造新流量，推进很多拍
    for i in range(6):
        engine.add_request(state, f"/later-{i}", warm)
    _drain(state)
    assert state.tick > tc + 5

    snap_early = build_view(state, w2, tc)
    snap_late = build_view(state, w2, state.tick - 1)
    # 同一所选拍两次查询结果完全一致（快照语义）
    assert build_view(state, w2, tc) == snap_early
    # 不同拍取数不同：早期拍指令未收齐，最新拍已收齐
    assert any(not ins["complete"] for ins in snap_early["instructions"].values())
    assert all(ins["complete"] for ins in snap_late["instructions"].values())
    assert (snap_early["encoder_recv_by_tick"]
            < snap_late["encoder_recv_by_tick"])
    # 查询是只读的：历史、事件数、拍号都不变
    h, e, t = len(state.history), len(state.event_log), state.tick
    build_view(state, w2, tc)
    assert (len(state.history), len(state.event_log), state.tick) == (h, e, t)
    print(f"OK 旧头块回查：拍{tc}与拍{state.tick - 1}视图各自独立，查询只读")


def test_shared_instruction_bytes_across_header_blocks():
    """多个头块引用同一条指令：引擎只存一份字节，响应按 instr_id 去重。"""
    state = engine.create_session(max_blocked=8, budget=64)
    warm = [("x-trace-id", "trace-shared-xyz")]
    engine.add_request(state, "/w1", warm)
    engine.add_request(state, "/w2", warm)  # 产生插入指令
    s3 = engine.add_request(state, "/w3", warm)  # 引用同一批表项
    s4 = engine.add_request(state, "/w4", warm)  # 再次引用
    _drain(state)

    v3 = build_view(state, s3, state.tick - 1)
    v4 = build_view(state, s4, state.tick - 1)
    ids3 = {r["instr_id"] for r in v3["refs"]}
    ids4 = {r["instr_id"] for r in v4["refs"]}
    assert ids3 and ids3 == ids4, "两个头块应引用同一批指令"
    # 引擎侧：每个绝对索引只有一条指令档案，字节只存一份
    creates = [i for i in state.instructions if i.creates_entry]
    assert len(creates) == len({i.abs_index for i in creates})
    # 响应侧：instructions 以 instr_id 为键，重复引用不重复占条目
    assert len(v3["instructions"]) == len(ids3)
    for iid, ins in v3["instructions"].items():
        assert ins["hex"] == state.instructions[int(iid)].data.hex()
    # 请求对象里只存指令 id，不存字节
    assert all(isinstance(r["instr_id"], int) for r in state.streams[s3].refs)
    print(f"OK 字节共享：流 {s3}/{s4} 共用指令 {sorted(ids3)}，全表各存一份")


def test_evicted_entry_still_queryable():
    """表项后来被淘汰：原指令字节与收齐拍仍可查，淘汰状态按所选拍取数。"""
    state = engine.create_session(max_blocked=8, budget=512)
    sids = {}
    for i in range(80):
        h = [("x-req-id", f"req-{i:03d}-" + "v" * 60)]
        engine.add_request(state, f"/a{i}", h)
        sids[i] = engine.add_request(state, f"/b{i}", h)
        for _ in range(3):  # 让确认回传，编码器才会持续插入直至淘汰旧项
            engine.advance_tick(state)
    _drain(state)

    evicted = [i for i in state.instructions
               if i.creates_entry and i.evicted_after_inserts is not None]
    assert evicted, "80 对长值头应把早期表项挤出 4096B 的表"
    assert state.eviction_exact

    sid0 = sids[0]
    req0 = state.streams[sid0]
    # 最新拍：/b0 引用的表项已被淘汰，但原指令字节、字节范围、收齐拍都在
    view = build_view(state, sid0, state.tick - 1)
    assert view["instructions"], "淘汰后仍应查到原指令"
    for ins in view["instructions"].values():
        assert ins["complete"] and ins["complete_tick"] is not None
        assert ins["evicted"] is True
        assert ins["hex"], "淘汰后原指令字节仍可查"
    # 收齐当拍：同一批表项当时还在表
    view_old = build_view(state, sid0, req0.header_complete_tick)
    assert all(ins["evicted"] is False for ins in view_old["instructions"].values())
    print(f"OK 淘汰可查：{len(evicted)} 条表项被淘汰，/b0 的原指令仍可回查"
          f"（收齐拍视图显示当时在表）")


def test_wraparound_real_encoding_points_to_original_entries():
    """计数回绕（RIC>256）后，引用仍指向原表项：以探测内容做端到端校验。"""
    state = engine.create_session(max_blocked=8, budget=512)
    vals = {}
    for i in range(300):
        vals[i] = f"req-{i:03d}-" + "v" * 60
        h = [("x-req-id", vals[i])]
        engine.add_request(state, f"/a{i}", h)
        engine.add_request(state, f"/b{i}", h)
        for _ in range(3):
            engine.advance_tick(state)
    _drain(state)
    assert len(state.insert_ids) > 256, "需要 256+ 次插入才能触发回绕"

    wrapped = checked = 0
    for s in state.streams.values():
        if not s.refs:
            continue
        enc_ric = qi.parse_header_block(s.header_block).items[0]["detail"][
            "required_insert_count"]
        if s.hb_ric > 256:
            wrapped += 1
            assert enc_ric != s.hb_ric, "线上编码值应已回绕"
        if s.path.startswith("/b"):
            i = int(s.path[2:])
            for r in s.refs:
                ins = state.instructions[r["instr_id"]]
                if ins.entry_name == "x-req-id":
                    checked += 1
                    assert ins.entry_value == vals[i], (
                        f"{s.path} 的引用应指向插入 {vals[i][:16]}… 的原指令")
    assert wrapped > 0 and checked == 300
    print(f"OK 回绕后仍指向原表项：{wrapped} 个头块 RIC>256，"
          f"{checked} 条引用端到端校验通过")


def test_query_validation():
    state = engine.create_session(max_blocked=2, budget=24)
    sid = engine.add_request(state, "/x", [("x-k", "v-1234567890")])
    # 头块未收齐
    try:
        build_view(state, sid, 0)
    except ProvenanceError as exc:
        assert "尚未收齐" in str(exc)
    else:
        raise AssertionError("未收齐应报错")
    tc = _tick_until_complete(state, sid)
    _drain(state)
    # 所选拍早于收齐拍 / 晚于最新已结束拍 / 流不存在
    for bad_tick, frag in [(tc - 1, "早于"), (state.tick, "尚未结束")]:
        try:
            build_view(state, sid, bad_tick)
        except ProvenanceError as exc:
            assert frag in str(exc), (bad_tick, exc)
        else:
            raise AssertionError(f"tick={bad_tick} 应被拒绝")
    try:
        build_view(state, 999, tc)
    except ProvenanceError as exc:
        assert "不存在" in str(exc)
    else:
        raise AssertionError("未知流应报错")
    print("OK 查询校验：未收齐/过早拍/未来拍/未知流均被拒绝")


def test_instruction_log_bookkeeping():
    """指令日志账本：范围衔接、只增不减、每拍末累计单调、设置指令在册。"""
    state = engine.create_session(max_blocked=2, budget=16)
    engine.add_request(state, "/a", [("x-k", "v-abcdefghij")])
    engine.add_request(state, "/a", [("x-k", "v-abcdefghij")])
    _drain(state)
    # 首条指令是 Set Dynamic Table Capacity，不创建表项
    assert state.instructions[0].name == "Set Dynamic Table Capacity"
    assert not state.instructions[0].creates_entry
    # 字节范围无缝衔接并覆盖全部已排队字节
    pos = 0
    for ins in state.instructions:
        assert ins.start == pos
        pos = ins.end
    assert pos == state.encoder_stream_total
    # 每拍末累计与拍数一致且单调不减；最终值等于实时计数
    assert len(state.encoder_recv_by_tick) == state.tick
    assert all(a <= b for a, b in zip(state.encoder_recv_by_tick,
                                      state.encoder_recv_by_tick[1:]))
    assert state.encoder_recv_by_tick[-1] == state.encoder_recv_bytes
    # 插入指令的 end 序列升序（bisect 的前提）
    assert state.insert_end_positions == sorted(state.insert_end_positions)
    print("OK 指令账本：范围衔接、逐拍累计单调、插入序列升序")


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print(f"\n全部 {len(tests)} 项来源查询自测通过 ✔")
