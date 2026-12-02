# VLAN PVID 迁移本地演练（FastAPI + UDP 802.1Q）

机房两台交换机互联口默认 VLAN（PVID）从 **10 改到 20** 的本地演练环境。
两个 FastAPI 实例各模拟一台交换机（A/B），数据面走 **本地 UDP 双向实发以太网帧**
（UDP payload 即不含 FCS 的原始以太网帧，支持 802.1Q 单标签与无标签帧），
控制面提供两阶段改配、在途帧暂扣与失败恢复；所有操作都能从 `/docs` 完成。

**关键 VLAN 30 双路冗余保活**：两交换机之间有两条独立本地 UDP 链路（link1/link2），
VLAN 30 带标签帧在发送端被原样复制、两路实发，收端按方向独立序号去重受理，
单条互联线丢包时 VLAN 30 仍可收帧；每条链路支持单独丢包/暂存下一份副本并手动放行。

## 演练规则（与需求逐条对应）

| 规则 | 实现 |
| --- | --- |
| 两端接收 VLAN 10/20/30 的 802.1Q 带标签帧 | 放行列表恒为 `[10, 20, 30]`，带标签帧按标签 VID 交付，与 PVID 无关 |
| 无标签帧按收端默认 VLAN 交付 | 入端口无标签帧按收端当前 `default_vlan`(PVID) 归类 |
| 改配时已受理帧仍须送到对端相同 VLAN | 暂扣帧记录**受理时 VLAN**，放行时按该 VLAN 交付，不按新 PVID 重新归类 |
| 旧无标签帧可暂扣 | `/hold` 开启后，无标签帧入端口即暂扣（带标签帧默认照常通行） |
| VLAN 30 也要照常通行 | 暂扣窗口只拦无标签帧；带标签帧（含 30）全程即时交付，测试已覆盖 |
| 成功后两端用无标签帧收发 VLAN 20 | 改配提交后新无标签帧 `delivered_vlan=20`，测试已覆盖 |
| 可让一端拒绝改配 | `/reconfigure` 支持 `reject_at: "A"|"B"` 故障注入 |
| 失败时两端恢复默认 VLAN 10 | prepare/commit 任一失败触发两端 rollback，PVID 强制回 10，暂扣帧仍可放行 |
| Docker Compose 启动 | 见下文；`docker compose up --build` 即可 |
| 从 /docs 查两端配置和每帧实收 VLAN | `/config`、`/config/peer`、`/frames`、`/frames/peer` |

## 关键 VLAN 30 双路冗余（单路丢包保活）

两交换机之间新增**第二条本地 UDP 链路**，与原链路完全对等：

| 链路 | 容器内端口 | 本地双进程端口（A / B） | 用途 |
| --- | --- | --- | --- |
| link1（原链路） | UDP 9000 | 19000 / 19002 | 普通帧（VLAN10/20、无标签）+ VLAN30 副本 1 |
| link2（冗余） | UDP 9001 | 19001 / 19003 | 仅 VLAN30 副本 2 |

### 冗余规则（与需求逐条对应）

| 规则 | 实现 |
| --- | --- |
| 一条互联线丢包时 VLAN30 继续收帧 | 发送端对同一 VLAN30 带标签帧（同一 frame_id、同一 `v30_seq`）在 link1/link2 **两路实发**，收端任一链路收到首份有效副本即受理 |
| 从 /docs 选发送端 | 仍用 `POST /send-frame` 选 `sender=A|B`、`vlan=30`，双发由发送端自动完成，无需新接口 |
| 每路可单独丢掉下一份副本 | `POST /v30/link/drop-next`（+ `/peer`），body `{"link": 1\|2}`；一次性，触发后自动解除，也可 `/v30/link/disarm` 提前取消 |
| 每路可单独暂存下一份副本，暂存后手动发出 | `POST /v30/link/stash-next` 把副本拦在序号窗口之前存入暂存队列；`GET /v30/stash` 查看；`POST /v30/stash/release` 手动发出（可按 link 过滤，默认 FIFO 全部） |
| 首份有效副本按原规则受理，可交付也可暂扣 | 受理复用原带标签帧规则：放行列表校验、`hold_all` 时入暂扣队列；同一序号只受理一次 |
| 各方向独立递增编号 | A→B 与 B→A 各有独立 `v30_seq` 计数器，从 1 开始；序号写入帧 JSON 元数据，链路本身不依赖额外封装 |
| 收端只记以最大已受理序号结尾的 64 个位置 | `seqwindow.SequenceWindow`：窗口恒为 `[max_accepted-63, max_accepted]`，max 推进即清理窗外位置，内存有界 |
| 窗内从未受理的帧晚到也须受理 | 暂存副本放行时重新过窗口：落在窗内且未受理 → 正常受理交付 |
| 重复副本丢弃 | 同一序号第二份副本（含暂存放行的）判定 `duplicate`，只记日志不受理 |
| 落窗旧帧丢弃 | `seq < max_accepted-63` 判定 `out_of_window` 丢弃，按序号注册表同步清理 |
| 按序号查两路实收及实际交付 | `GET /v30/seq/{v30_seq}`（+ `/peer`）：`copies` 逐份列出 link 与事件（received/stashed/drop-armed/released/delivered/held/discarded），顶层给 `accepted`、`delivered_vlan`、`held`；另有 `GET /v30/status` 查窗口与两链路开关/计数 |
| 普通帧沿原链路收发 | VLAN10/20 与无标签帧仍只走 link1，且不消费 VLAN30 的 drop/stash 开关 |

### /docs 上的 VLAN30 操作手册

1. `POST /send-frame`，`vlan=30`、选 `sender` → 自动双路实发，响应含 `v30_seq`。
2. `GET /v30/status` 与 `/v30/status/peer`：看两端收方向窗口（max_accepted、window_low、
   64 位受理集合）与两链路的 `drop_next_armed`/`stash_next_armed`/`stashed_count`/实收计数。
3. 模拟单路丢包：`POST /v30/link/drop-next/peer`，body `{"link":1}`，再发一帧 →
   `/v30/seq/{seq}` 可见 link1 `drop-armed`、link2 `received+delivered`。
4. 模拟暂存晚到：`POST /v30/link/stash-next(/peer)` 挂一/两条链路 → 发帧后
   `GET /v30/stash(/peer)` 可见暂存副本（此时序号未受理）→
   `POST /v30/stash/release(/peer)` 手动发出，重新进入窗口判定。
5. `GET /v30/seq/{v30_seq}` 按序号核对两路实收事件与最终交付 VLAN。

## 目录结构

```
app/
  frames.py    # 802.1Q 以太网帧 build/parse（TPID 0x8100、TCI/VID、EtherType 0x88B5、v30_seq 元数据）
  seqwindow.py # VLAN30 收端序号窗口：以最大已受理序号结尾的 64 个位置，重复/落窗/晚到判定
  switch.py    # SwitchEngine：PVID/暂扣/两阶段改配原语、双 UDP endpoint、VLAN30 双发与逐链路丢包/暂存、按序号追踪
  models.py    # Pydantic 请求/响应模型
  main.py      # FastAPI 路由 + 两交换机协调器（prepare/commit/rollback、VLAN30 冗余控制面）
scripts/
  run_local.sh / stop_local.sh   # 无 Docker 时的双 uvicorn 进程启停（各 2 个 UDP 端口）
  drill.py                       # 端到端自动演练（120 条断言，含 VLAN30 双路冗余场景 4）
  test_seqwindow.py              # 序号窗口 64 位边界单元测试（不依赖网络）
Dockerfile / docker-compose.yml  # compose 暴露 9000/9001 两个 UDP 端口
```

## 快速开始

### 方式一：Docker Compose（交付目标环境）

```bash
docker compose up --build
# 交换机 A 的 Swagger:  http://localhost:18000/docs
# 交换机 B 的 Swagger:  http://localhost:18001/docs
```

容器内：HTTP 8000（API）、UDP 9000（link1）/UDP 9001（link2），两容器接入同一 bridge
网络，通过服务名 `switch-a`/`switch-b` 互访。

### 方式二：本地双进程（本仓库实测所用，无 Docker 环境）

```bash
bash scripts/run_local.sh          # A: HTTP 18000/UDP 19000+19001，B: HTTP 18001/UDP 19002+19003
python3 -I scripts/drill.py        # 全自动演练 + 断言（无 venv 时见脚本 EXTRA_PYTHONPATH）
python3 scripts/test_seqwindow.py  # 序号窗口单元测试
bash scripts/stop_local.sh
```

> 本环境系统 Python 无 pip/venv，依赖装在独立目录并通过
> `EXTRA_PYTHONPATH=/path/to/pylibs bash scripts/run_local.sh` 注入；
> 演练脚本用 `PYTHONPATH=/path/to/pylibs python3 scripts/drill.py` 运行。

## /docs 操作手册（成功路径）

1. `POST /reset`：两端恢复 PVID=10、清空日志与暂扣队列。
2. `POST /send-frame`：`sender` 选 A/B，`vlan` 选 10/20/30 发带标签帧；
   `vlan` 留空（null）发无标签帧。
3. `POST /hold` + `POST /hold/peer`：两端开启无标签帧暂扣（改配窗口）。
4. 再发若干无标签帧 → `GET /held`、`GET /held/peer` 可见暂扣队列及每帧受理 VLAN。
5. 期间发 VLAN 10/20/30 带标签帧，`GET /frames*` 可见它们照常即时交付。
6. `POST /reconfigure`，body `{"new_pvid": 20}`：两阶段 prepare→commit。
7. `POST /held/release` 与 `/held/release/peer`（`{"discard": false}`）：
   旧帧按受理时 VLAN 10 交付；日志 note 明确写"不重新归类"。
8. `POST /hold/off`、`/hold/off/peer` 关暂扣，再发无标签帧 → 实收 VLAN 20。
9. 失败演练：`POST /reconfigure` body `{"new_pvid": 30, "reject_at": "B"}`，
   响应与两端 `/config` 均显示 PVID 回到 10。

## 帧日志字段（`GET /frames`）

`direction`(tx/rx)、`tagged`、`wire_vlan`(链路上的标签 VID)、
`delivered_vlan`(**实际交付 VLAN**)、`held`、`note`、`raw_len`、`raw_hex`
（完整原始帧十六进制，可直接核对 0x8100 标签位置）、时间戳；
VLAN30 帧另带 `link`(1/2，收/发该副本的链路) 与 `v30_seq`(方向独立序号)。
VLAN30 同一 frame_id 在收端会有两条 rx 日志（每链路一条），但只有一条 `delivered_vlan=30`。

## 实测结果

- `python3 scripts/test_seqwindow.py` → **序号窗口单元测试全部通过**：
  首帧受理、重复丢弃、窗内空缺晚到受理、64 位边界（max-63 含/下界外丢）、
  跳跃推进整体淘汰、reset 复位、非法序号报错。
- `python3 scripts/drill.py` → **120/120 断言通过**（原 77 条 PVID 演练断言零回归，
  新增场景 4 共 43 条 VLAN30 冗余断言），覆盖：
  - 基线：VLAN 10/20/30 带标签帧按标签交付；无标签帧按 PVID=10 交付；
    `raw_hex` 校验带标签帧含 `8100`、无标签帧无 802.1Q 头。
  - 成功路径：暂扣旧无标签帧（受理 VLAN=10）→ 改配 PVID 10→20 →
    放行后旧帧仍交付 VLAN 10（不重新归类）；新无标签帧交付 VLAN 20；
    VLAN 10 与 VLAN 30 带标签帧全程通行；暂扣窗口内 VLAN 30 即时交付。
  - 失败恢复：B（及 A）拒绝注入均可触发 prepare 阶段中止，两端 PVID 回 10、
    无悬挂事务；在途暂扣帧按受理 VLAN 继续交付；回滚后新无标签帧重新按 VLAN 10 交付。
  - VLAN30 双路冗余：
    1. 同一帧两路实发、两链路各实收一份；首份受理交付、第二份记重复丢弃，同一帧只受理一次；
    2. **单路丢包**：link1 丢掉下一份副本后，link2 副本仍按 VLAN30 受理交付（保活成功），
       drop-next 一次性触发后自动解除；
    3. **暂存后放行**：两路副本都暂存时放行前序号不受理、窗口不前进；手动 FIFO 放行后
       第一份受理交付、第二份重复丢弃；事件链（stashed→released→delivered/duplicate）可按序号查；
    4. 窗内晚到：一帧 link1 暂存 + link2 丢弃，先推进窗口再放行，仍在 64 窗内 → 晚到仍受理；
    5. 落窗旧帧：暂存帧在窗口被 65 个新帧整体推过下界后放行 → 判定落窗丢弃；
    6. 普通帧隔离：VLAN10/20/无标签帧只走 link1、不带 v30_seq，且不消费 V30 的 drop/stash 开关；
    7. 两方向序号独立（A→B 与 B→A 各自从 1 递增）；hold_all 暂扣与冗余受理只发生一次的交互；
       disarm 取消挂起开关；reset 清空窗口/注册表/暂存/注入状态。
  - 健壮性：UDP 双向收发计数正确；畸形/空 UDP 数据报被丢弃并记日志，服务不中断。
- 另经 curl 手工复核 `/docs`（HTTP 200）、OpenAPI 中 16 个 `/v30/*` 路径齐全、
  单路丢包与双路暂存放行两个点名场景的实际 JSON 返回。

## 待补项 / 简化说明

1. **未在真实 Docker 守护进程中验证**：当前环境无 root、无 Docker、用户命名空间被禁，
   仅完成 compose 文件 YAML 静态校验（9000/9001 UDP 两端口、服务名互指）；
   等价行为用本地双 uvicorn 进程（4 个 UDP 端口）实测。
2. 以太网帧为**模拟封装**：EtherType 0x88B5 是演练自定义值，payload 是 JSON 元数据；
   未接真实 AF_PACKET/网卡，不含 FCS，不模拟 STP/VTP/LLDP 等控制平面协议；
   第二条"链路"是同一 bridge/lo 上的第二个 UDP 端口，不模拟真实物理链路损伤与时延。
3. 放行 VLAN 列表固定 [10,20,30]，未做动态 allowed-VLAN 增删与 tag 剥离/重打（egress untag）。
4. 两阶段改配是应用层协调，没有 Raft/Paxos 等共识；commit 阶段对端宕机的极端脑裂场景
   仅做尽力回滚并在响应中提示手动 `/restore`，没有租约/ fencing。
5. 状态仅在内存，重启即丢；帧日志环形缓冲上限 500 条，无持久化与鉴权（仅本地演练用途）。
6. 暂扣为按端口全量暂扣（默认只拦无标签帧），未实现按 ACL/流表的选择性暂扣与限流。
7. VLAN30 冗余的丢包/暂存是"下一份副本"一次性开关，未做按比例持续丢包、乱序/时延注入；
   序号窗口只防重复与落窗，不做重传缓存（重传依赖对端手动放行暂存副本或重新发帧）；
   链路健康没有主动心跳/BFD 式探测，故障注入完全由控制面 API 驱动。
8. 暂存队列与按序号注册表是有界内存结构（注册表防御性封顶 256，正常受 64 位窗口约束），
   未落盘；两端时钟未同步，事件时间戳仅用于人工辨认，不参与窗口判定。
