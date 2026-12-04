# QPACK 指令迟到阻塞模拟台

网关上线 HTTP/3 之前，用来回答一个问题：**QPACK 编码器指令迟到时，哪些请求会被卡住？卡多久？**

用 Flask 做控制台、pylsqpack 做真实 QPACK 编解码，把“网络”抽象成逐拍（tick）推进的字节调度器：
每个拍有统一的字节发送额度，请求头块、编码器指令、解码器反馈都按 pylsqpack 实际编码出的
**真实 QPACK 字节**入队，共享每拍额度；各流内部严格保序，编码器指令流可以随时暂停/恢复。

## 功能清单

| 需求 | 实现 |
| --- | --- |
| 开场设置阻塞流上限、每拍字节数 | 初始化表单 → `Decoder(capacity, max_blocked)` + 全局 `budget` |
| 逐拍推进 | “推进一拍”按钮 / `POST /api/tick`，每拍返回实发字节与分流明细 |
| 两拍之间加入请求头 | 任意时刻 `POST /api/request`，立即用 `Encoder.encode()` 真实编码入队 |
| 暂停/恢复编码器指令流 | `POST /api/encoder/pause|resume`，暂停期间指令继续排队但不发送 |
| 真实 QPACK 字节、共享额度、流内保序 | 所有字节来自 pylsqpack；固定调度顺序（请求流 ID 升序 → 编码器流 → 解码器流），同流按队列头发送 |
| 缺表项的流显示等待 | 解码器抛 `StreamBlocked` → 流状态 `waiting`，进入阻塞列表 |
| 能独立解码的流照常交付 | RIC=0 的自包含头块不依赖动态表，直接交付 |
| 表项到齐后继续解码 | `feed_encoder()` 返回解除阻塞的流 ID，`resume_header()` 恢复，**每条流只交付一次** |
| 解码器反馈送回编码器 | Section Acknowledgement / Insert Count Increment 字节进解码器流，占后续拍额度，`feed_decoder()` 回送 |
| 各流交付拍 + 每拍实发字节 | 历史表逐拍展示：额度、实发、分流字节、本拍交付、仍在等待 |
| 阻塞复现样例 | “载入阻塞复现样例”一键编排；`examples/reproduce_blocking.py` 可脚本复现 |
| **头块表项来源查询** | 请求流列表点开已收齐的头块 → 第 4b 节面板：动态表引用还原为绝对索引，逐条列出创建该表项的编码器指令在编码器流上的字节范围、到所选拍末已收字节数、未入表/已入表（收齐拍）、是否已淘汰 |
| Docker Compose 启动 | `docker compose up --build`，访问 http://localhost:8000 |

另外内置 QPACK 字节解析器（`app/qpack_inspect.py`），可解析头块前缀（RIC/Base）、
Indexed/Literal 字段表示、编码器四类指令、解码器三类反馈，页面第 8 节可直接粘 HEX 解析。

## 头块表项来源查询（第 4b 节）

网关维护者在头块等表项时，最关心“还缺哪段编码器指令”。点击请求流列表中已收齐头块
一行的“表项来源 ▸”，面板回答这个问题：

* **绝对索引还原**：头块收齐当拍，引擎快照解码器已完成的插入数，按 RFC 9204
  §4.5.1 的回绕算法还原 Required Insert Count 与 Base，把块内相对/Post-Base 索引
  换算成绝对索引——插入计数回绕（mod 2·MaxEntries）后仍指向原表项；
* **任选观察拍**：从头块收齐当拍起任选一拍已结束的拍，查看创建各表项的指令在
  编码器流上的字节范围 `[start, end)`，以及到该拍末该指令已收到的字节数；
* **入表状态**：指令未收齐就标“未入表”，收齐才显示收齐拍（不剧透未来的拍）；
* **淘汰可查**：指令日志只增不减，表项后来被挤出动态表，原指令字节、字节范围、
  收齐拍仍然可查，淘汰状态按所选拍取数（在表/已淘汰）；
* **快照语义**：面板开着也能继续推进模拟，回查结果仍按所选拍取数；查询只读
  预建索引（每拍末编码器流累计字节、指令表、该请求的引用列表），不重放旧拍、
  不扫描其他请求；
* **字节共享**：多个头块（或同一头块的多个字段）引用同一条指令时，原始指令字节
  全表只存一份，按 `instr_id` 引用，响应里也以 `instr_id` 去重。

实现要点：

* `app/engine.py` 维护编码器流账本：每条指令一份 `EncoderInstr` 档案（字节范围、
  原始字节、创建的表项绝对索引），`encoder_recv_by_tick` 记录每拍末累计已收字节；
* 表项尺寸（淘汰模型需要精确的名/值长度，而线上字节是 Huffman 编码的）由一个
  **探测解码器**离线重放指令流、再用探测头块引用新表项还原得到；
* `app/provenance.py` 负责 RIC 回绕还原、引用提取和按拍组装视图；
* 新端点 `GET /api/header_block/<stream_id>/entries?tick=N`。

顺带修复了展示解析器的两个位级 bug（此前会影响索引还原的正确性）：

1. 头块前缀 Base 的 **S 位**应是第二字节最高位 `0x80`（原代码误用 `0x40`）；
2. 带前缀字符串的 **H 位**紧邻长度前缀上方（原代码多加了固定位数，Huffman
   标志恒为 False）。

## 实测得到的 ls-qpack 行为（pylsqpack 1.1.3）

模拟台不是手写状态机，所有字节交给 pylsqpack，因此能观察到真实编码器的启发式：

1. **第 1 次出现的 name+value**：只发字面量（头块 RIC=0，自包含，永不阻塞）。
2. **第 2 次完全相同出现**：生成 `Insert With Name Reference` 编码器指令，头块 RIC>0；
   指令若迟到，该流进入 `waiting`。
3. **第 3 次起**：头块直接引用动态表项，不再产生新指令，但仍依赖前面那条指令到达。
4. **风险流上限**：引用未确认表项的“风险流”数量达到协商的 `max_blocked` 后，编码器
   **主动回退为自包含字面量**（RIC=0），从源头保证不超过阻塞流上限；`max_blocked=0` 时完全不插表。
5. 编码器指令允许**分段到达**：半截指令期间流保持阻塞，补齐的当拍由 `feed_encoder` 解除。
6. 反馈字节由 `feed_header`/`resume_header` 的返回值给出（本版本 pylsqpack 无 `flush_userdata`），
   包含 Section Acknowledgement（`0x80` 前缀）与 Insert Count Increment（`0x40` 前缀）。

## 快速开始

### Docker Compose

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

### 本地直接运行

```bash
python3 -m pip install -r requirements.txt
python3 -m flask --app app.server run --host 0.0.0.0 --port 8000
```

### 自测

```bash
PYTHONPATH=. python3 tests/test_engine.py      # 10 项：阻塞/恢复/额度/反馈/上限回退/分片
PYTHONPATH=. python3 tests/test_inspector.py   # 9 项：三类 QPACK 字节解析 + 位级回归
PYTHONPATH=. python3 tests/test_provenance.py  # 10 项：表项来源查询（见下）
PYTHONPATH=. python3 examples/reproduce_blocking.py  # 端到端阻塞复现脚本
```

`tests/test_provenance.py` 覆盖本功能的验收点：

* RIC 回绕还原（RFC 9204 §4.5.1.1 原文例子 + 一/两轮回绕 + 解码器落后场景）；
* 阻塞流收齐当拍查为“未入表”，恢复后查到收齐拍，旧拍回查结果不变；
* **指令跨拍**：budget=8 时指令分片到达，中间拍显示部分字节（与逐拍账本逐字节一致）；
* **旧头块回查**：推进数十拍后按各所选拍取数互不干扰，查询不改引擎状态；
* 多个头块/字段引用同一指令时字节只存一份（响应按 instr_id 去重）；
* 80 对长值头把早期表项挤出 4096B 的表后，原指令仍可回查；
* 300 对请求触发插入计数回绕（99 个头块 RIC>256），300 条引用端到端校验
  仍指向原表项（以探测解码器还原的表项内容为准）。

## 页面操作：手工复现一次阻塞

1. 开场填 `max_blocked=2`、`budget=24`，点“初始化会话”。
2. 加入两次完全相同的请求（`:path` 可不同，附加头相同，如 `x-trace-id: trace-demo-aaaa`）。
3. 点“暂停编码器指令流”。
4. 再加入一次带相同附加头的请求（会引用缺失表项）和一个不带自定义头的请求（自包含）。
5. 逐拍推进：引用缺失表项的流进入 **等待表项**，自包含流照常 **已交付**。
6. 点“恢复编码器指令流”继续推进：指令到齐当拍，等待中的流交付，解码器反馈随后占额度回送。
7. 历史表给出每拍实发字节与每个流的交付拍。

## HTTP API

| 方法/路径 | 作用 |
| --- | --- |
| `POST /api/session` `{max_blocked, budget}` | 初始化会话 |
| `GET  /api/state` | 全量状态 |
| `POST /api/tick` | 推进一拍，返回本拍记录与新状态 |
| `POST /api/request` `{path, method?, headers?}` | 两拍之间加入请求（headers 支持数组或 `name: value` 多行文本） |
| `POST /api/encoder/pause` / `/resume` | 暂停/恢复编码器指令流 |
| `POST /api/budget` `{budget}` | 运行中调整每拍额度 |
| `POST /api/sample/blocking` | 一键载入阻塞复现样例 |
| `GET  /api/header_block/<sid>/entries?tick=N` | 表项来源查询：已收齐头块的动态表引用 → 创建各表项的指令（字节范围/拍末已收/收齐拍/淘汰状态） |
| `GET  /api/decode?kind=header|encoder|decoder&hex=...` | QPACK 字节解析 |

## 目录结构

```
app/
  engine.py          # 模拟引擎：会话、入队、逐拍调度、阻塞/恢复、反馈闭环、指令档案账本
  provenance.py      # 表项来源查询：RIC 回绕还原、引用提取、按拍组装视图
  qpack_inspect.py   # 展示用 QPACK 字节解析（无 Huffman 解码，只标注）
  server.py          # Flask 路由
  templates/index.html
  static/app.js, style.css
tests/               # 29 项自测
examples/reproduce_blocking.py
Dockerfile, docker-compose.yml, requirements.txt
```

## 已知边界 / 待补项

- 单进程内存态、单会话：刷新/多用户共享同一状态；后续可加 session 隔离或持久化。
- 调度策略是固定的全局流顺序，未实现优先级帧、流级流量窗口；目标是教学可解释，不是真实网卡调度。
- 解析器不做 Huffman 解压，字符串以 hex + 长度标注（表项内容则由探测解码器精确还原）。
- 动态表容量固定 4096 字节（`engine.TABLE_CAPACITY`），暂未在开场表单暴露；
  淘汰模型假定容量不变（本模拟台不会中途改容量）。
- 表项淘汰模型按编码器侧完整插入序列推演，用“到所选拍末解码器已完成插入数”
  对照；若探测解码器意外失败则降级为“未知”，不影响其余查询。
- 未模拟连接关闭、`cancel_stream` 的 UI 入口（引擎依赖的 pylsqpack 已提供该原语，接线即可）。
- 来源查询面板为单头块视图；暂不支持并排比较两个头块，或导出某拍的完整指令清单。
- 沙箱环境无 Docker daemon，Dockerfile 已用等价的 flask 启动命令在本地验证；
  首次 `docker compose build` 需能访问 PyPI 拉取 manylinux wheel。
