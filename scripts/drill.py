#!/usr/bin/env python3 -I
"""端到端演练脚本（仅依赖 httpx，可用 `python3 -I` 直接运行）。

覆盖两条主线并逐条断言：
  场景 1 成功路径：暂扣"旧无标签帧"→ PVID 10→20 → 旧帧按受理时 VLAN 10 交付，
                   VLAN 10/20/30 带标签帧全程通行，新无标签帧按 VLAN 20 交付。
  场景 2 失败恢复：B 拒绝改配 → 两端 PVID 都回到 10，已受理帧继续交付。

用法:
  python3 -I scripts/drill.py                # 默认本地双进程端口
  BASE=http://127.0.0.1:18000 python3 -I scripts/drill.py
"""

from __future__ import annotations

import os
import site
import sys
import time

# 允许以 `python3 -I` 运行：隔离模式默认不加载 user site，这里显式补回，
# 但仍保持 cwd 不进入 sys.path（避免工作目录里的同名模块被误导入）。
for _p in site.getsitepackages() + [site.getusersitepackages()]:
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.append(_p)

import httpx

BASE = os.environ.get("BASE", "http://127.0.0.1:18000").rstrip("/")
TIMEOUT = 10.0

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
INFO = "\033[36mINFO\033[0m"

results: list[tuple[bool, str]] = []
# frame_id -> (说明, 期望收端, 期望 tagged, 期望 delivered_vlan)
expectations: dict[str, tuple[str, str, bool, int | None]] = {}


def check(cond: bool, msg: str, detail: str = "") -> None:
    results.append((bool(cond), msg))
    tag = PASS if cond else FAIL
    print(f"[{tag}] {msg}" + (f"  -- {detail}" if detail and not cond else ""))


def wait_ready(c: httpx.Client) -> None:
    for _ in range(40):
        try:
            if c.get("/config").status_code == 200 and \
               c.get("/config/peer").status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise SystemExit("服务未就绪，请先运行 scripts/run_local.sh 或 docker compose up")


def send(c: httpx.Client, sender: str, vlan: int | None, text: str) -> dict:
    r = c.post("/send-frame", json={"sender": sender, "vlan": vlan, "text": text})
    r.raise_for_status()
    return r.json()


def expect(fid: str, receiver: str, tagged: bool, delivered: int | None) -> None:
    expectations[fid] = (f"由 {receiver} 接收, tagged={tagged}, 交付 VLAN={delivered}",
                         receiver, tagged, delivered)


def find_frame(frames: list[dict], fid: str) -> dict | None:
    """同一 frame_id 可能有多条日志（暂扣 -> 放行），优先取最终交付记录。"""
    matches = [f for f in frames if f["frame_id"] == fid]
    if not matches:
        return None
    delivered = [f for f in matches if f["delivered_vlan"] is not None]
    return delivered[-1] if delivered else matches[-1]


def verify_frames(c: httpx.Client, stage: str) -> None:
    """到两端日志里逐条核对已登记帧的实收 VLAN。"""
    # 当前实例是 A，/frames 取 A，/frames/peer 取 B
    logs_a = c.get("/frames").json()
    logs_b = c.get("/frames/peer").json()
    pool = {"A": logs_a, "B": logs_b}
    for fid, (desc, receiver, tagged, delivered) in expectations.items():
        f = find_frame(pool[receiver], fid)
        ok = (f is not None and f["tagged"] == tagged
              and f["delivered_vlan"] == delivered)
        check(ok, f"[{stage}] 帧 {fid} {desc}",
              detail=(f"实际: {f}" if not ok else ""))


def section(title: str) -> None:
    print(f"\n===== {title} =====")


def main() -> int:
    with httpx.Client(base_url=BASE, timeout=TIMEOUT) as c:
        wait_ready(c)

        # ------------------------------------------------------------ 0. 重置
        section("0. 演练重置（两端恢复 PVID=10，清空日志/暂扣）")
        r = c.post("/reset", params={"clear_logs": "true"})
        r.raise_for_status()
        cfg_a, cfg_b = c.get("/config").json(), c.get("/config/peer").json()
        check(cfg_a["default_vlan"] == 10 and cfg_b["default_vlan"] == 10,
              "两端初始默认 VLAN 均为 10",
              detail=f"A={cfg_a['default_vlan']} B={cfg_b['default_vlan']}")
        check(cfg_a["allowed_vlans"] == [10, 20, 30],
              "两端放行 VLAN 列表恒为 [10, 20, 30]")

        # ------------------------------------------------------------ 1. 基线
        section("1. 基线：VLAN 10/20/30 带标签帧 + 无标签帧(PVID=10)")
        f1 = send(c, "A", 10, "A->B tagged v10 基线")
        f2 = send(c, "A", 20, "A->B tagged v20 基线")
        f3 = send(c, "B", 30, "B->A tagged v30 基线")
        f4 = send(c, "A", None, "A->B 无标签 基线")
        f5 = send(c, "B", None, "B->A 无标签 基线")
        expect(f1["frame_id"], "B", True, 10)
        expect(f2["frame_id"], "B", True, 20)
        expect(f3["frame_id"], "A", True, 30)
        expect(f4["frame_id"], "B", False, 10)
        expect(f5["frame_id"], "A", False, 10)
        verify_frames(c, "基线")
        sample = c.get("/frames/peer").json()
        tagged_rx = next(x for x in sample if x["frame_id"] == f1["frame_id"])
        check(tagged_rx["raw_len"] >= 18 and "8100" in tagged_rx["raw_hex"][24:32],
              "UDP payload 为真实以太网帧（含 0x8100 802.1Q 标签）",
              detail=f"hex={tagged_rx['raw_hex'][:40]}... len={tagged_rx['raw_len']}")
        untag_tx = f4
        check("8100" not in untag_tx["raw_hex"][24:32],
              "无标签帧 12/13 字节后直接是 EtherType，无 802.1Q 头",
              detail=f"hex={untag_tx['raw_hex'][:40]}...")

        # ------------------------------------------------- 2. 成功路径：暂扣+改配
        section("2. 成功路径：两端开启无标签帧暂扣，改配 PVID 10 -> 20")
        c.post("/hold", json={"tagged_too": False}).raise_for_status()
        c.post("/hold/peer", json={"tagged_too": False}).raise_for_status()

        # 2.1 暂扣窗口里的旧无标签帧（受理时 PVID 仍为 10）
        old_a = send(c, "A", None, "旧无标签帧 A->B（应暂扣于 B，受理 VLAN=10）")
        old_b = send(c, "B", None, "旧无标签帧 B->A（应暂扣于 A，受理 VLAN=10）")
        time.sleep(0.3)
        held_b = c.get("/held/peer").json()
        held_a = c.get("/held").json()
        check(any(h["frame_id"] == old_a["frame_id"] and h["accepted_vlan"] == 10
                  for h in held_b), "旧帧在 B 端暂扣且受理 VLAN 记录为 10")
        check(any(h["frame_id"] == old_b["frame_id"] and h["accepted_vlan"] == 10
                  for h in held_a), "旧帧在 A 端暂扣且受理 VLAN 记录为 10")

        # 2.2 暂扣窗口里带标签帧仍照常通行（含 VLAN 30）
        v30 = send(c, "A", 30, "暂扣窗口内 VLAN30 带标签帧，必须照常通行")
        v10 = send(c, "B", 10, "暂扣窗口内 VLAN10 带标签帧，必须照常通行")
        expect(v30["frame_id"], "B", True, 30)
        expect(v10["frame_id"], "A", True, 10)
        verify_frames(c, "暂扣窗口带标签帧")

        # 2.3 两阶段改配
        r = c.post("/reconfigure", json={"new_pvid": 20}).json()
        check(r["success"] and r["final_default_vlans"] == {"A": 20, "B": 20},
              "改配成功：两端 PVID 均为 20", detail=str(r["logs"]))

        # 2.4 放行暂扣旧帧：必须按受理时 VLAN 10 交付，而不是新 PVID 20
        rel_b = c.post("/held/release/peer", json={"discard": False}).json()
        rel_a = c.post("/held/release", json={"discard": False}).json()
        check(rel_b["count"] == 1 and rel_a["count"] == 1,
              "两端各放行 1 个暂扣帧")
        expect(old_a["frame_id"], "B", False, 10)
        expect(old_b["frame_id"], "A", False, 10)
        verify_frames(c, "暂扣旧帧放行")
        # 显式核对放行日志里的 note，防止"恰好"通过
        logs_b = c.get("/frames/peer").json()
        rel_entry = next(x for x in logs_b if x["frame_id"] == old_a["frame_id"]
                         and x["delivered_vlan"] is not None)
        check("受理时 VLAN 10" in rel_entry["note"] and "不重新归类" in rel_entry["note"],
              "放行日志明确标注：按受理时 VLAN 10 交付，不按新 PVID 20 重新归类",
              detail=rel_entry["note"])

        # 2.5 关闭暂扣，新无标签帧按 VLAN 20 交付；带标签帧各回各家
        c.post("/hold/off").raise_for_status()
        c.post("/hold/off/peer").raise_for_status()
        new_a = send(c, "A", None, "新无标签帧 A->B（改配后应按 VLAN20 交付）")
        new_b = send(c, "B", None, "新无标签帧 B->A（改配后应按 VLAN20 交付）")
        v20 = send(c, "A", 20, "改配后 VLAN20 带标签帧")
        v10b = send(c, "B", 10, "改配后 VLAN10 带标签帧仍通行（旧 VLAN 未被拆除）")
        expect(new_a["frame_id"], "B", False, 20)
        expect(new_b["frame_id"], "A", False, 20)
        expect(v20["frame_id"], "B", True, 20)
        expect(v10b["frame_id"], "A", True, 10)
        verify_frames(c, "改配后")
        check(c.get("/held").json() == [] and c.get("/held/peer").json() == [],
              "暂扣队列已清空")

        # ------------------------------------------------- 3. 失败恢复
        section("3. 失败路径：B 拒绝改配，两端回滚 PVID 20 -> 10，在途帧继续交付")
        # 3.1 再开暂扣，制造在途帧
        c.post("/hold", json={"tagged_too": False}).raise_for_status()
        c.post("/hold/peer", json={"tagged_too": False}).raise_for_status()
        inflight = send(c, "A", None, "失败演练在途帧（B 暂扣，受理 VLAN=20）")
        time.sleep(0.2)
        check(any(h["frame_id"] == inflight["frame_id"] for h in c.get("/held/peer").json()),
              "失败演练前在途帧已被 B 暂扣")

        # 3.2 注入 B 拒绝
        r = c.post("/reconfigure", json={"new_pvid": 30, "reject_at": "B"}).json()
        check(not r["success"] and r["phase"] == "prepare",
              "B 拒绝后改配整体失败（prepare 阶段中止）", detail=str(r["logs"]))
        check(r["final_default_vlans"] == {"A": 10, "B": 10},
              "回滚后两端默认 VLAN 都恢复为 10", detail=str(r["final_default_vlans"]))
        check(c.get("/config").json()["prepared_pvid"] is None
              and c.get("/config/peer").json()["prepared_pvid"] is None,
              "两端均无悬挂的改配事务")

        # 3.3 在途帧继续按受理时 VLAN 交付
        c.post("/held/release/peer", json={"discard": False}).raise_for_status()
        expect(inflight["frame_id"], "B", False, 20)
        verify_frames(c, "失败恢复-在途帧")

        # 3.4 回滚后无标签帧重新按 VLAN 10 交付
        c.post("/hold/off").raise_for_status()
        after = send(c, "B", None, "回滚后无标签帧 B->A（应按 VLAN10 交付）")
        expect(after["frame_id"], "A", False, 10)
        verify_frames(c, "回滚后")

        # ------------------------------------------------- 4. VLAN30 双路冗余
        section("4. VLAN30 双路冗余：双发/序号窗口/单路丢包/暂存放行/普通帧隔离")
        c.post("/reset", params={"clear_logs": "true"}).raise_for_status()
        expectations.clear()  # 前面场景的日志已被 reset 清空，重新登记预期
        time.sleep(0.2)

        # 4.0 基线：VLAN30 帧同一序号两路实发，首份受理、重复丢弃
        s0 = c.get("/v30/status").json()          # A 的收方向（B->A）
        s0p = c.get("/v30/status/peer").json()    # B 的收方向（A->B）
        check(s0["window"]["size"] == 64 and s0["window"]["max_accepted"] is None,
              "收端序号窗口大小 64，初始为空")
        check({l["link"] for l in s0["links"]} == {1, 2},
              "每端有 link1/link2 两条本地 UDP 链路")

        f30a = send(c, "A", 30, "冗余基线 A->B VLAN30")
        f30b = send(c, "B", 30, "冗余基线 B->A VLAN30")
        time.sleep(0.3)
        check(f30a["v30_seq"] == 1 and f30b["v30_seq"] == 1,
              "两个方向的 VLAN30 序号各自从 1 独立递增")
        rec_b = c.get(f"/v30/seq/peer/{f30a['v30_seq']}").json()
        rec_a = c.get(f"/v30/seq/{f30b['v30_seq']}").json()
        links_b = sorted(e["link"] for e in rec_b["copies"] if e["event"] == "received")
        links_a = sorted(e["link"] for e in rec_a["copies"] if e["event"] == "received")
        check(links_b == [1, 2] and links_a == [1, 2],
              "同一 VLAN30 帧在两条链路各实收一份", detail=str(rec_b["copies"]))
        check(rec_b["accepted"] and rec_b["delivered_vlan"] == 30,
              "B 端首份有效副本受理并按 VLAN30 交付")
        st_b = c.get("/v30/status/peer").json()
        check(st_b["window"]["max_accepted"] == 1
              and all(l["rx_copy_count"] == 1 for l in st_b["links"]),
              "窗口最大已受理序号=1，两链路各实收 1 份")
        # 帧日志里同一 frame_id 在收端有两条 rx（每链路一条），仅一条交付
        logs_b = c.get("/frames/peer").json()
        rx_entries = [x for x in logs_b if x["frame_id"] == f30a["frame_id"]]
        check(sorted(x["link"] for x in rx_entries) == [1, 2]
              and sum(1 for x in rx_entries if x["delivered_vlan"] == 30) == 1,
              "收端日志：两条链路各一条 rx 记录，但同一帧只受理/交付一次")
        dup_notes = [x["note"] for x in rx_entries if "重复副本" in x["note"]]
        check(len(dup_notes) == 1, "后到的副本被明确记为重复副本丢弃")

        # 4.1 单路丢包：B 的 link1 丢掉下一份副本，link2 仍送达
        c.post("/v30/link/drop-next/peer", json={"link": 1}).raise_for_status()
        armed = c.get("/v30/status/peer").json()
        check(armed["links"][0]["drop_next_armed"] is True,
              "B 端 link1 已挂 drop-next（仅作用于下一份 VLAN30 副本）")
        floss = send(c, "A", 30, "单路丢包 A->B：link1 应丢，link2 应送达")
        time.sleep(0.3)
        rec = c.get(f"/v30/seq/peer/{floss['v30_seq']}").json()
        recv_links = sorted(e["link"] for e in rec["copies"] if e["event"] == "received")
        drop_links = sorted(e["link"] for e in rec["copies"] if e["event"] == "drop-armed")
        check(drop_links == [1] and recv_links == [2],
              "link1 副本在入窗口前被丢弃，仅 link2 实收", detail=str(rec["copies"]))
        check(rec["accepted"] and rec["delivered_vlan"] == 30,
              "一条互联线丢包时 VLAN30 仍靠第二条链路受理交付（关键 VLAN 保活）")
        st = c.get("/v30/status/peer").json()
        check(st["links"][0]["drop_next_armed"] is False,
              "drop-next 只生效一次，触发后自动解除")
        check(st["window"]["max_accepted"] == 2,
              "B 收方向窗口最大已受理序号推进到 2")
        # 反方向再来一帧，两链路恢复正常
        frec = send(c, "B", 30, "恢复后 B->A 两路都应收到")
        time.sleep(0.3)
        rec2 = c.get(f"/v30/seq/{frec['v30_seq']}").json()
        check(sorted(e["link"] for e in rec2["copies"] if e["event"] == "received") == [1, 2],
              "故障注入只打一份，后续帧两链路恢复双收")

        # 4.2 暂存后放行：两路都暂存 → 手动发出后才受理
        c.post("/v30/link/stash-next/peer", json={"link": 1}).raise_for_status()
        c.post("/v30/link/stash-next/peer", json={"link": 2}).raise_for_status()
        fstash = send(c, "A", 30, "两路暂存 A->B：放行前收端不得受理")
        time.sleep(0.3)
        rec = c.get(f"/v30/seq/peer/{fstash['v30_seq']}").json()
        check(rec["accepted"] is False and rec["delivered_vlan"] is None,
              "两份副本都被暂存，放行前序号未受理、无交付")
        stash = c.get("/v30/stash/peer").json()["stashed"]
        check(sorted(s["link"] for s in stash) == [1, 2]
              and all(s["v30_seq"] == fstash["v30_seq"] for s in stash),
              "B 端暂存队列含该序号的两份副本，分别来自 link1/link2")
        check(c.get("/v30/status/peer").json()["window"]["max_accepted"] == 2,
              "暂存副本不进入序号窗口，最大已受理序号仍为 2")
        # 放行第一份 → 受理交付；放行第二份 → 重复丢弃
        rel1 = c.post("/v30/stash/release/peer", json={"link": 1}).json()
        check(rel1["released"] == 1 and rel1["entries"][0]["delivered_vlan"] == 30,
              "手动发出 link1 暂存副本后按 VLAN30 受理交付")
        rel2 = c.post("/v30/stash/release/peer", json={"link": 2}).json()
        rel2_entry = rel2["entries"][0]
        check(rel2_entry["delivered_vlan"] is None and "重复副本" in rel2_entry["note"],
              "随后发出的 link2 副本命中重复，丢弃；同一帧仍只受理一次")
        rec = c.get(f"/v30/seq/peer/{fstash['v30_seq']}").json()
        events = [(e["link"], e["event"]) for e in rec["copies"]]
        check((1, "released") in events and (2, "released") in events
              and (1, "stashed") in events and (2, "stashed") in events,
              "按序号可查到 暂存→手动放行→受理/重复 的完整事件链", detail=str(events))
        check(c.get("/v30/stash/peer").json()["stashed"] == [],
              "暂存队列已清空")

        # 4.3 暂存期间更高序号已受理 → 放行后落窗判定（仍在 64 窗内 → 晚到受理）
        c.post("/v30/link/stash-next/peer", json={"link": 1}).raise_for_status()
        c.post("/v30/link/drop-next/peer", json={"link": 2}).raise_for_status()
        flate = send(c, "A", 30, "link1 暂存 + link2 丢弃 A->B")
        time.sleep(0.3)
        check(c.get(f"/v30/seq/peer/{flate['v30_seq']}").json()["accepted"] is False,
              "该序号两份副本均未生效，暂未受理")
        fnew = send(c, "A", 30, "后续正常帧 A->B，先把窗口推进")
        time.sleep(0.3)
        check(c.get(f"/v30/seq/peer/{fnew['v30_seq']}").json()["accepted"] is True,
              "后续帧正常受理，窗口向前推进")
        rel = c.post("/v30/stash/release/peer", json={}).json()
        entry = rel["entries"][0]
        check(entry["v30_seq"] == flate["v30_seq"] and entry["delivered_vlan"] == 30,
              "窗内从未受理的帧晚到（暂存放行）仍须受理并交付", detail=entry["note"])
        check(c.get(f"/v30/seq/peer/{flate['v30_seq']}").json()["accepted"] is True,
              "按序号查询确认晚到帧最终受理")

        # 4.4 普通帧只走 link1，且不受链路故障注入影响
        c.post("/v30/link/drop-next/peer", json={"link": 1}).raise_for_status()
        c.post("/v30/link/stash-next/peer", json={"link": 1}).raise_for_status()
        f10 = send(c, "A", 10, "普通 VLAN10 帧：link1 挂了 V30 注入也不应受影响")
        f20 = send(c, "A", 20, "普通 VLAN20 帧同上")
        fu = send(c, "A", None, "普通无标签帧同上")
        time.sleep(0.3)
        expect(f10["frame_id"], "B", True, 10)
        expect(f20["frame_id"], "B", True, 20)
        expect(fu["frame_id"], "B", False, 10)
        verify_frames(c, "普通帧隔离")
        for x in c.get("/frames/peer").json():
            if x["frame_id"] in (f10["frame_id"], f20["frame_id"], fu["frame_id"]):
                check(x["link"] == 1 and x["v30_seq"] is None,
                      f"普通帧 {x['frame_id']} 只走原链路 link1 且无 V30 序号")
        st = c.get("/v30/status/peer").json()
        check(st["links"][0]["drop_next_armed"] is True
              and st["links"][0]["stash_next_armed"] is True,
              "普通帧不消费 V30 的 drop/stash 开关（仍挂起等待下一份 V30 帧）")
        c.post("/v30/link/disarm/peer", json={"link": 1}).raise_for_status()
        check(not any(l["drop_next_armed"] or l["stash_next_armed"]
                      for l in c.get("/v30/status/peer").json()["links"]),
              "disarm 可手动取消挂起的注入开关")

        # 4.5 hold_all 与冗余的交互：首份副本受理即暂扣，重复副本仍丢弃
        c.post("/hold/peer", json={"tagged_too": True}).raise_for_status()
        fhold = send(c, "A", 30, "hold_all 期间 VLAN30：首份受理暂扣，第二份重复丢弃")
        time.sleep(0.3)
        rec = c.get(f"/v30/seq/peer/{fhold['v30_seq']}").json()
        check(rec["accepted"] is True and rec["held"] is True
              and rec["delivered_vlan"] is None,
              "首份有效副本按原规则受理但暂扣（受理只发生一次）")
        held_peer = c.get("/held/peer").json()
        check(any(h["frame_id"] == fhold["frame_id"] and h["v30_seq"] == fhold["v30_seq"]
                  for h in held_peer), "暂扣队列可见该 VLAN30 帧及其序号")
        rel = c.post("/held/release/peer", json={"discard": False}).json()
        check(rel["count"] == 1 and rel["entries"][0]["delivered_vlan"] == 30,
              "暂扣 VLAN30 帧放行后按受理时 VLAN30 交付")
        rec = c.get(f"/v30/seq/peer/{fhold['v30_seq']}").json()
        check(rec["held"] is False and rec["delivered_vlan"] == 30,
              "按序号查询状态同步为已交付、未暂扣")
        c.post("/hold/off/peer").raise_for_status()

        # 4.6 reset 清空冗余状态
        c.post("/reset", params={"clear_logs": "true"}).raise_for_status()
        time.sleep(0.2)
        st = c.get("/v30/status").json()
        check(st["window"]["max_accepted"] is None and st["tracked_seqs"] == []
              and all(l["rx_copy_count"] == 0 and not l["drop_next_armed"]
                      and not l["stash_next_armed"] and l["stashed_count"] == 0
                      for l in st["links"]),
              "reset 后窗口、注册表、链路注入开关与暂存队列全部复位")
        unknown = c.get("/v30/seq/999").json()
        check(unknown["tracked"] is False and unknown["copies"] == [],
              "查询从未见过的序号返回 tracked=false 而不是报错")

        # 4.7 落窗旧帧端到端：暂存 65 份副本期间推进窗口，最早一份落窗后丢弃
        c.post("/v30/link/stash-next/peer", json={"link": 1}).raise_for_status()
        c.post("/v30/link/drop-next/peer", json={"link": 2}).raise_for_status()
        fold = send(c, "A", 30, "落窗试验：最早一份，link1 暂存 / link2 丢弃")
        time.sleep(0.2)
        old_seq = fold["v30_seq"]
        # 再发 65 个正常帧把收端窗口整体推过 old_seq（窗口仅留 max 结尾 64 位）
        for i in range(65):
            send(c, "A", 30, f"落窗试验推进帧 {i}")
        time.sleep(0.8)
        st = c.get("/v30/status/peer").json()
        check(st["window"]["max_accepted"] == old_seq + 65
              and st["window"]["window_low"] == old_seq + 2,
              "65 个推进帧后窗口下界越过最早暂存帧", detail=str(st["window"]))
        rel = c.post("/v30/stash/release/peer", json={}).json()
        old_entry = next(e for e in rel["entries"] if e["v30_seq"] == old_seq)
        check(old_entry["delivered_vlan"] is None and "落窗旧帧" in old_entry["note"],
              "落窗旧帧即使晚到也丢弃（64 位窗口之外不受理）", detail=old_entry["note"])
        old_rec = c.get(f"/v30/seq/peer/{old_seq}").json()
        check(old_rec["tracked"] is False or old_rec["accepted"] is False,
              "落窗序号已被注册表按窗口清理或从未受理")
        check(c.get("/v30/stash/peer").json()["stashed"] == [],
              "暂存队列最终清空")

        # ------------------------------------------------------------ 汇总
        section("汇总")
        total = len(results)
        passed = sum(1 for ok, _ in results if ok)
        print(f"{passed}/{total} 项断言通过")
        for ok, msg in results:
            if not ok:
                print(f"  未通过: {msg}")
        return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
