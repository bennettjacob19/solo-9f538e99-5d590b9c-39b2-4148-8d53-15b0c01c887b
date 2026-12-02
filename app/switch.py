"""交换机引擎：默认 VLAN(PVID) 状态、暂扣队列、UDP 收发与帧日志。

设计要点
--------
- 每台交换机一个 SwitchEngine，asyncio UDP endpoint 收发原始以太网帧。
- 带标签帧：VID ∈ allowed_vlans 即按该 VID 交付，与 PVID 无关。
- 无标签帧：入端口时按当前 default_pvid 归类；改配窗口可暂扣，
  暂扣帧放行时按"受理时"记录的 VLAN 交付，而不是放行时的新 PVID。
- 改配采用两阶段（prepare / commit / abort），协调逻辑见 main.py。

VLAN 30 双路冗余（关键 VLAN 保活）
----------------------------------
- 每条互联方向有两条独立本地 UDP 链路（link1/link2，各自独立端口）。
- VLAN 30 带标签帧在发送端被**原样复制、两路实发**，元数据带方向独立递增序号 v30_seq；
  VLAN 10/20 与无标签等普通帧仍只走 link1（原链路）。
- 每条链路可单独对"下一份 VLAN30 副本"执行：丢弃（drop-next）或暂存（stash-next，
  暂存副本进入本端队列，可经 API 手动放行）。
- 收端对每个方向序号只受理一次：首份有效副本按原规则受理（可即时交付或暂扣），
  重复副本丢弃；落窗旧帧丢弃；窗口为"以最大已受理序号结尾的 64 个位置"，
  窗内从未受理的帧晚到仍受理（见 seqwindow.SequenceWindow）。
"""

from __future__ import annotations

import asyncio
import itertools
import socket
import threading
import uuid
from collections import deque
from datetime import datetime
from typing import Optional

from . import frames
from .frames import DRILL_ETHERTYPE, MAC_SW_A, MAC_SW_B, build_frame, parse_frame
from .seqwindow import (
    ACCEPT,
    DUPLICATE,
    OUT_OF_WINDOW,
    WINDOW_SIZE,
    SequenceWindow,
)

DEFAULT_PVID = 10
ALLOWED_VLANS = (10, 20, 30)
REDUNDANT_VLAN = 30
MAX_LOG = 500
# 按序号查询的有界注册表上限（窗口本身只有 64 个位置，这里只做防御性封顶）
MAX_V30_REGISTRY = 256
LINKS = (1, 2)

_PEER = {"A": "B", "B": "A"}
_MAC = {"A": MAC_SW_A, "B": MAC_SW_B}
_PEER_MAC = {"A": MAC_SW_B, "B": MAC_SW_A}


def _now() -> str:
    return datetime.now().isoformat(timespec="milliseconds")


class ReconfigureRejected(Exception):
    """故障注入：该端拒绝改配。"""


class _UdpProtocol(asyncio.DatagramProtocol):
    """单条链路的接收协议；link 标识数据报从哪条本地 UDP 链路收到。"""

    def __init__(self, engine: "SwitchEngine", link: int):
        self.engine = engine
        self.link = link

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: D401
        # 处理逻辑很短且全程在锁内，直接在事件循环线程里做
        try:
            self.engine.handle_inbound(data, self.link)
        except Exception as exc:  # pragma: no cover - 防御性
            self.engine.append_log_note(f"link{self.link} 收包处理异常: {exc!r}")

    def error_received(self, exc) -> None:  # pragma: no cover - 防御性
        self.engine.append_log_note(f"link{self.link} UDP socket 错误: {exc!r}")


class SwitchEngine:
    def __init__(self, name: str, udp_host: str, udp_port: int,
                 peer_udp_host: str, peer_udp_port: int,
                 udp_port_2: Optional[int] = None,
                 peer_udp_port_2: Optional[int] = None):
        assert name in ("A", "B")
        self.name = name
        self.peer_name = _PEER[name]
        self.mac = _MAC[name]
        self.peer_mac = _PEER_MAC[name]
        self.udp_host = udp_host
        # 两条本地 UDP 链路：link1 为原链路，link2 为冗余链路
        self.udp_ports = {
            1: udp_port,
            2: udp_port_2 if udp_port_2 is not None else udp_port + 1,
        }
        self.peer_endpoints = {
            1: (peer_udp_host, peer_udp_port),
            2: (peer_udp_host,
                peer_udp_port_2 if peer_udp_port_2 is not None else peer_udp_port + 1),
        }

        self._lock = threading.RLock()
        self._default_pvid: int = DEFAULT_PVID
        self._allowed: tuple[int, ...] = ALLOWED_VLANS
        self._hold_untagged = False
        self._hold_all = False
        # frame_id -> {raw, accepted_vlan, tagged, held_since, meta...}
        self._held: dict[str, dict] = {}
        self._logs: deque[dict] = deque(maxlen=MAX_LOG)
        self._seq = itertools.count(1)
        self._tx_count = 0
        self._rx_count = 0
        self._prepared_pvid: Optional[int] = None
        self._config_generation = 0

        # ---- VLAN 30 双路冗余状态（本端作为收端，方向 = 对端 -> 本端）----
        # 发送方向的序号计数：A->B 与 B->A 各自独立递增
        self._v30_tx_seq = itertools.count(1)
        # 收端序号窗口：以最大已受理序号结尾的 64 个位置
        self._v30_window = SequenceWindow(WINDOW_SIZE)
        # 逐链路故障注入开关与计数
        self._drop_next: dict[int, bool] = {1: False, 2: False}
        self._stash_next: dict[int, bool] = {1: False, 2: False}
        self._link_rx: dict[int, int] = {1: 0, 2: 0}
        # 暂存副本（在序号窗口判定之前拦截），FIFO
        self._stashed: deque[dict] = deque()
        # v30_seq -> 按序号的实收/交付追踪记录
        self._v30_registry: dict[int, dict] = {}

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._transports: dict[int, asyncio.DatagramTransport] = {}
        self._tx_socks: dict[int, socket.socket] = {}

    # ---------- 生命周期 ----------

    async def start_udp(self) -> None:
        self._loop = asyncio.get_running_loop()
        for link in LINKS:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((self.udp_host, self.udp_ports[link]))
            sock.setblocking(False)
            # 每条链路一个独立发送 socket，与接收 socket 分离，避免收发互相干扰
            tx_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self._tx_socks[link] = tx_sock
            _, transport = await self._loop.create_datagram_endpoint(
                lambda link=link: _UdpProtocol(self, link), sock=sock
            )
            self._transports[link] = transport

    async def stop_udp(self) -> None:
        for transport in self._transports.values():
            transport.close()
        for sock in self._tx_socks.values():
            sock.close()

    # ---------- 日志 ----------

    def _log(self, direction: str, frame_id: str, tagged: bool,
             wire_vlan: Optional[int], delivered_vlan: Optional[int],
             text: str, held: bool = False, note: str = "",
             raw_hex: str = "", link: Optional[int] = None,
             v30_seq: Optional[int] = None) -> dict:
        entry = {
            "seq": next(self._seq),
            "frame_id": frame_id,
            "direction": direction,
            "sender": self.name if direction == "tx" else self.peer_name,
            "receiver": self.peer_name if direction == "tx" else self.name,
            "tagged": tagged,
            "wire_vlan": wire_vlan,
            "delivered_vlan": delivered_vlan,
            "text": text,
            "held": held,
            "note": note,
            "raw_len": len(raw_hex) // 2 if raw_hex else 0,
            "raw_hex": raw_hex,
            "link": link,
            "v30_seq": v30_seq,
            "timestamp": _now(),
        }
        self._logs.append(entry)
        return entry

    def append_log_note(self, note: str) -> None:
        with self._lock:
            self._log("rx", f"note-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=note)

    def get_logs(self) -> list[dict]:
        with self._lock:
            return list(self._logs)

    # ---------- 配置快照 ----------

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "name": self.name,
                "default_vlan": self._default_pvid,
                "allowed_vlans": list(self._allowed),
                "mac": self.mac,
                "peer": self.peer_name,
                "peer_mac": self.peer_mac,
                "hold_untagged": self._hold_untagged,
                "hold_all": self._hold_all,
                "prepared_pvid": self._prepared_pvid,
                "config_generation": self._config_generation,
                "held_count": len(self._held),
                "tx_count": self._tx_count,
                "rx_count": self._rx_count,
                "drill_ethertype": f"0x{DRILL_ETHERTYPE:04x}",
                "v30_redundant_links": list(LINKS),
                "v30_udp_ports": dict(self.udp_ports),
            }

    # ---------- 发送 ----------

    def _new_frame_id(self) -> str:
        return f"{self.name}-{uuid.uuid4().hex[:8]}"

    def send_frame(self, vid: Optional[int], text: str,
                   frame_id: Optional[str] = None) -> dict:
        """构帧并通过 UDP 实发到对端。vid=None 发无标签帧。

        VLAN 30 带标签帧：同一帧（同一 frame_id、同一 v30_seq）在 link1/link2 双发；
        其余普通帧：仍只走原链路 link1。
        """
        frame_id = frame_id or self._new_frame_id()
        if self._tx_socks.get(1) is None:
            raise RuntimeError("UDP 尚未启动")

        if vid == REDUNDANT_VLAN:
            v30_seq = next(self._v30_tx_seq)
            meta = {
                "frame_id": frame_id,
                "sender": self.name,
                "sender_pvid": self._default_pvid,
                "sender_hold": self._hold_untagged,
                "v30_seq": v30_seq,
            }
            raw = build_frame(self.peer_mac, self.mac, vid, meta, text)
            for link in LINKS:
                self._tx_socks[link].sendto(raw, self.peer_endpoints[link])
            with self._lock:
                self._tx_count += 2
                entry = self._log(
                    "tx", frame_id, True, vid, None, text,
                    note=(f"VLAN30 关键帧双路冗余发送：同一带标签帧在 link1/link2 各实发一份，"
                          f"方向序号 v30_seq={v30_seq}（{self.name}->{self.peer_name} 独立递增）"),
                    raw_hex=raw.hex(), v30_seq=v30_seq,
                )
            return entry

        meta = {
            "frame_id": frame_id,
            "sender": self.name,
            "sender_pvid": self._default_pvid,
            "sender_hold": self._hold_untagged,
        }
        raw = build_frame(self.peer_mac, self.mac, vid, meta, text)
        self._tx_socks[1].sendto(raw, self.peer_endpoints[1])
        with self._lock:
            self._tx_count += 1
            if vid is None:
                note = f"无标签帧出端口；对端将按其默认 VLAN 归类（本端当前 PVID={self._default_pvid}）"
            else:
                note = f"802.1Q 带标签帧，VID={vid}（普通帧，仅走原链路 link1）"
            entry = self._log("tx", frame_id, vid is not None, vid, None, text,
                              note=note, raw_hex=raw.hex(), link=1)
        return entry

    # ---------- 接收 ----------

    def handle_inbound(self, data: bytes, link: int = 1) -> dict:
        try:
            info = parse_frame(data)
        except frames.FrameError as exc:
            self.append_log_note(f"丢弃无法解析的帧: {exc}")
            raise
        frame_id = info["frame_id"] or "unknown"
        text = info.get("text", "")
        with self._lock:
            self._rx_count += 1
            self._link_rx[link] = self._link_rx.get(link, 0) + 1

            # ---- VLAN 30 双路冗余路径 ----
            if info["tagged"] and info["vid"] == REDUNDANT_VLAN:
                v30_seq = info.get("v30_seq")
                if not isinstance(v30_seq, int) or v30_seq < 1:
                    # 防御：无冗余序号的 VLAN30 帧按普通带标签帧规则受理
                    self._v30_log_event(
                        None, frame_id, text, link, "received",
                        note="VLAN30 帧缺少 v30_seq，按普通带标签帧处理",
                    )
                    return self._accept_tagged(frame_id, info["vid"], text, data, link, None)
                return self._handle_v30(v30_seq, frame_id, text, data, link)

            # ---- 普通帧原路径（VLAN10/20 带标签、无标签；只可能来自 link1）----
            if info["tagged"]:
                return self._accept_tagged(frame_id, info["vid"], text, data, link, None)
            accepted = self._default_pvid
            if self._hold_untagged:
                return self._hold_frame(frame_id, accepted, False, data, text,
                                        f"无标签帧在改配窗口被暂扣，受理 VLAN={accepted}（当前 PVID）",
                                        link=link)
            return self._log(
                "rx", frame_id, False, None, accepted, text,
                note=f"无标签帧按收端默认 VLAN(PVID={accepted}) 交付",
                raw_hex=data.hex(), link=link,
            )

    # ----- VLAN 30 冗余处理 -----

    def _v30_ensure_record(self, v30_seq: int, frame_id: str, text: str) -> dict:
        rec = self._v30_registry.get(v30_seq)
        if rec is None:
            rec = {
                "v30_seq": v30_seq,
                "frame_id": frame_id,
                "text": text,
                "wire_vlan": REDUNDANT_VLAN,
                "accepted": False,
                "delivered_vlan": None,
                "held": False,
                "copies": [],
            }
            self._v30_registry[v30_seq] = rec
        return rec

    def _v30_log_event(self, v30_seq: Optional[int], frame_id: str, text: str,
                       link: Optional[int], event: str, note: str = "") -> None:
        if v30_seq is None:
            # 无冗余序号的防御分支不进入按序号注册表
            return
        rec = self._v30_ensure_record(v30_seq, frame_id, text)
        rec["copies"].append(
            {"link": link, "event": event, "note": note, "timestamp": _now()}
        )

    def _prune_v30_registry(self) -> None:
        """窗口只保留 64 个位置；注册表同步清理窗外序号，并做防御性封顶。"""
        low = self._v30_window.window_low
        if low is not None:
            for seq in [s for s in self._v30_registry if s < low]:
                self._v30_registry.pop(seq, None)
        if len(self._v30_registry) > MAX_V30_REGISTRY:
            for seq in sorted(self._v30_registry)[:-MAX_V30_REGISTRY]:
                self._v30_registry.pop(seq, None)

    def _handle_v30(self, v30_seq: int, frame_id: str, text: str,
                    data: bytes, link: int) -> dict:
        """处理一份从指定链路收到的 VLAN30 副本（调用方已持锁）。"""
        # 1) 逐链路故障注入：drop-next / stash-next 只作用于下一份 VLAN30 副本
        if self._drop_next.get(link):
            self._drop_next[link] = False
            self._v30_log_event(v30_seq, frame_id, text, link, "drop-armed",
                                note=f"link{link} 已配置丢包，该副本在入序号窗口前被丢弃")
            return self._log(
                "rx", frame_id, True, REDUNDANT_VLAN, None, text,
                note=f"VLAN30 v30_seq={v30_seq} link{link} 副本命中丢包注入，丢弃（另一路不受影响）",
                raw_hex=data.hex(), link=link, v30_seq=v30_seq,
            )
        if self._stash_next.get(link):
            self._stash_next[link] = False
            self._stashed.append({
                "v30_seq": v30_seq, "frame_id": frame_id, "text": text,
                "raw": data, "link": link, "stashed_since": _now(),
            })
            self._v30_log_event(v30_seq, frame_id, text, link, "stashed",
                                note=f"link{link} 副本被暂存，等待手动 /v30/stash/release")
            return self._log(
                "rx", frame_id, True, REDUNDANT_VLAN, None, text,
                note=(f"VLAN30 v30_seq={v30_seq} link{link} 副本被暂存（未进入序号窗口），"
                      f"可经 /v30/stash/release 手动发出"),
                raw_hex=data.hex(), link=link, v30_seq=v30_seq,
            )

        # 2) 序号窗口判定：落窗旧帧 / 重复副本 / 首次受理
        verdict = self._v30_window.consider(v30_seq)
        self._v30_log_event(v30_seq, frame_id, text, link, "received",
                            note=f"link{link} 实收副本，窗口判定={verdict}")

        if verdict == OUT_OF_WINDOW:
            self._prune_v30_registry()
            return self._log(
                "rx", frame_id, True, REDUNDANT_VLAN, None, text,
                note=(f"VLAN30 v30_seq={v30_seq} 为落窗旧帧"
                      f"（窗口下界={self._v30_window.window_low}），丢弃"),
                raw_hex=data.hex(), link=link, v30_seq=v30_seq,
            )
        if verdict == DUPLICATE:
            return self._log(
                "rx", frame_id, True, REDUNDANT_VLAN, None, text,
                note=(f"VLAN30 v30_seq={v30_seq} 重复副本（link{link}），"
                      f"该序号已受理过，丢弃；同一帧只受理一次"),
                raw_hex=data.hex(), link=link, v30_seq=v30_seq,
            )

        # 3) 首份有效副本：按原带标签帧规则受理（仅一次）
        assert verdict == ACCEPT
        rec = self._v30_ensure_record(v30_seq, frame_id, text)
        rec["accepted"] = True
        self._prune_v30_registry()
        return self._accept_tagged(frame_id, REDUNDANT_VLAN, text, data, link, v30_seq)

    def _accept_tagged(self, frame_id: str, vid: int, text: str,
                       data: bytes, link: Optional[int],
                       v30_seq: Optional[int]) -> dict:
        """带标签帧的原受理规则：放行列表校验、hold_all 暂扣、按 VID 交付。"""
        if vid not in self._allowed:
            return self._log(
                "rx", frame_id, True, vid, None, text,
                note=f"VLAN {vid} 未在放行列表 {list(self._allowed)}，丢弃",
                raw_hex=data.hex(), link=link, v30_seq=v30_seq,
            )
        if self._hold_all:
            return self._hold_frame(
                frame_id, vid, True, data, text,
                f"带标签帧被暂扣（hold_all），受理 VLAN={vid}",
                link=link, v30_seq=v30_seq,
            )
        if v30_seq is not None:
            rec = self._v30_registry.get(v30_seq)
            if rec is not None:
                rec["delivered_vlan"] = vid
                rec["copies"].append(
                    {"link": link, "event": "delivered",
                     "note": f"首份有效副本经 link{link} 受理，按 VLAN {vid} 交付",
                     "timestamp": _now()}
                )
            note = (f"VLAN30 v30_seq={v30_seq} 首份有效副本经 link{link} 受理，"
                    f"按 802.1Q 标签 VLAN {vid} 交付；另一路副本到达后将按重复丢弃")
        else:
            note = f"802.1Q 标签匹配，按 VLAN {vid} 交付"
        return self._log(
            "rx", frame_id, True, vid, vid, text,
            note=note, raw_hex=data.hex(), link=link, v30_seq=v30_seq,
        )

    # ----- 逐链路故障注入 -----

    def arm_drop_next(self, link: int) -> dict:
        with self._lock:
            self._drop_next[link] = True
            return self.v30_status()

    def arm_stash_next(self, link: int) -> dict:
        with self._lock:
            self._stash_next[link] = True
            return self.v30_status()

    def disarm_link(self, link: int) -> dict:
        with self._lock:
            self._drop_next[link] = False
            self._stash_next[link] = False
            return self.v30_status()

    def list_stashed(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "v30_seq": item["v30_seq"],
                    "frame_id": item["frame_id"],
                    "link": item["link"],
                    "text": item["text"],
                    "stashed_since": item["stashed_since"],
                }
                for item in self._stashed
            ]

    def release_stashed(self, link: Optional[int] = None) -> dict:
        """手动发出暂存副本：重新走序号窗口判定（重复丢弃、落窗丢弃、窗内晚到受理）。"""
        results: list[dict] = []
        with self._lock:
            if link is None:
                pending = list(self._stashed)
                self._stashed.clear()
            else:
                pending = [item for item in self._stashed if item["link"] == link]
                self._stashed = deque(
                    item for item in self._stashed if item["link"] != link
                )
            for item in pending:
                self._v30_log_event(
                    item["v30_seq"], item["frame_id"], item["text"], item["link"],
                    "released", note="手动放行暂存副本，重新进入序号窗口判定",
                )
                results.append(self._handle_v30(
                    item["v30_seq"], item["frame_id"], item["text"],
                    item["raw"], item["link"],
                ))
        return {
            "switch": self.name,
            "released": len(pending),
            "remaining_stashed": len(self._stashed),
            "entries": results,
        }

    # ----- 按序号查询 -----

    def v30_get_seq(self, v30_seq: int) -> dict:
        with self._lock:
            rec = self._v30_registry.get(v30_seq)
            if rec is None:
                return {
                    "v30_seq": v30_seq, "frame_id": "", "direction": "rx",
                    "text": "", "wire_vlan": REDUNDANT_VLAN,
                    "accepted": False, "delivered_vlan": None, "held": False,
                    "tracked": False, "copies": [],
                }
            return {"direction": "rx", **rec, "tracked": True}

    def v30_list_seqs(self) -> list[int]:
        with self._lock:
            return sorted(self._v30_registry)

    def v30_status(self) -> dict:
        with self._lock:
            return {
                "direction": "rx",
                "window": self._v30_window.snapshot(),
                "links": [
                    {
                        "link": link,
                        "rx_copy_count": self._link_rx.get(link, 0),
                        "drop_next_armed": self._drop_next.get(link, False),
                        "stash_next_armed": self._stash_next.get(link, False),
                        "stashed_count": sum(1 for s in self._stashed if s["link"] == link),
                    }
                    for link in LINKS
                ],
                "tracked_seqs": sorted(self._v30_registry),
            }

    def _hold_frame(self, frame_id: str, accepted_vlan: int, tagged: bool,
                    raw: bytes, text: str, note: str,
                    link: Optional[int] = None,
                    v30_seq: Optional[int] = None) -> dict:
        self._held[frame_id] = {
            "raw": raw,
            "accepted_vlan": accepted_vlan,
            "tagged": tagged,
            "held_since": _now(),
            "text": text,
            "link": link,
            "v30_seq": v30_seq,
        }
        if v30_seq is not None:
            rec = self._v30_registry.get(v30_seq)
            if rec is not None:
                rec["held"] = True
                rec["copies"].append(
                    {"link": link, "event": "held",
                     "note": f"首份有效副本已受理，但因 hold_all 暂扣（受理 VLAN={accepted_vlan}）",
                     "timestamp": _now()}
                )
        return self._log("rx", frame_id, tagged,
                         accepted_vlan if tagged else None,
                         None, text, held=True, note=note, raw_hex=raw.hex(),
                         link=link, v30_seq=v30_seq)

    def list_held(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "frame_id": fid,
                    "sender": self.peer_name,
                    "accepted_vlan": item["accepted_vlan"],
                    "tagged": item["tagged"],
                    "held_since": item["held_since"],
                    "text": item["text"],
                    "link": item.get("link"),
                    "v30_seq": item.get("v30_seq"),
                }
                for fid, item in self._held.items()
            ]

    def release_held(self, discard: bool) -> list[dict]:
        """放行（按受理时 VLAN 交付）或丢弃全部暂扣帧。"""
        results: list[dict] = []
        with self._lock:
            pending = list(self._held.items())
            self._held.clear()
            for frame_id, item in pending:
                raw_hex = item["raw"].hex()
                v30_seq = item.get("v30_seq")
                link = item.get("link")
                if discard:
                    if v30_seq is not None:
                        rec = self._v30_registry.get(v30_seq)
                        if rec is not None:
                            rec["copies"].append(
                                {"link": None, "event": "discarded",
                                 "note": "暂扣的 VLAN30 首份副本被人工丢弃（受理已发生，序号不退回）",
                                 "timestamp": _now()}
                            )
                    results.append(self._log(
                        "rx", frame_id, item["tagged"],
                        item["accepted_vlan"] if item["tagged"] else None,
                        None, item["text"],
                        note=f"暂扣帧被人工丢弃（受理 VLAN={item['accepted_vlan']}）",
                        raw_hex=raw_hex, link=link, v30_seq=v30_seq,
                    ))
                    continue
                accepted = item["accepted_vlan"]
                if accepted not in self._allowed:
                    results.append(self._log(
                        "rx", frame_id, item["tagged"],
                        accepted, None, item["text"],
                        note=f"暂扣帧放行时 VLAN {accepted} 已不放行，丢弃",
                        raw_hex=raw_hex, link=link, v30_seq=v30_seq,
                    ))
                    continue
                if v30_seq is not None:
                    rec = self._v30_registry.get(v30_seq)
                    if rec is not None:
                        rec["held"] = False
                        rec["delivered_vlan"] = accepted
                        rec["copies"].append(
                            {"link": None, "event": "delivered",
                             "note": f"暂扣的 VLAN30 帧放行，按受理时 VLAN {accepted} 交付",
                             "timestamp": _now()}
                        )
                results.append(self._log(
                    "rx", frame_id, item["tagged"],
                    accepted if item["tagged"] else None, accepted,
                    item["text"],
                    note=(f"暂扣帧放行：按受理时 VLAN {accepted} 交付"
                          f"（放行时 PVID={self._default_pvid}，不重新归类）"),
                    raw_hex=raw_hex, link=link, v30_seq=v30_seq,
                ))
        return results

    # ---------- 暂扣开关 ----------

    def set_hold(self, tagged_too: bool) -> dict:
        with self._lock:
            self._hold_untagged = True
            self._hold_all = tagged_too
            return self.snapshot()

    def clear_hold(self) -> dict:
        with self._lock:
            self._hold_untagged = False
            self._hold_all = False
            return self.snapshot()

    # ---------- 两阶段改配 ----------

    def prepare(self, new_pvid: int, reject: bool = False) -> dict:
        with self._lock:
            if reject:
                raise ReconfigureRejected(
                    f"交换机 {self.name} 拒绝改配（故障注入），保持 PVID={self._default_pvid}"
                )
            if new_pvid == self._default_pvid:
                # 允许幂等：准备一个无变化的事务
                pass
            self._prepared_pvid = int(new_pvid)
            return {
                "name": self.name,
                "prepared_pvid": self._prepared_pvid,
                "current_pvid": self._default_pvid,
            }

    def commit(self) -> dict:
        with self._lock:
            if self._prepared_pvid is None:
                raise RuntimeError(f"交换机 {self.name} 没有待提交的改配事务")
            old = self._default_pvid
            self._default_pvid = self._prepared_pvid
            self._prepared_pvid = None
            self._config_generation += 1
            self._log("rx", f"cfg-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=f"PVID 提交: {old} -> {self._default_pvid}")
            return {"name": self.name, "default_vlan": self._default_pvid,
                    "generation": self._config_generation}

    def abort(self) -> dict:
        with self._lock:
            prepared = self._prepared_pvid
            self._prepared_pvid = None
            return {"name": self.name, "aborted_prepared": prepared,
                    "default_vlan": self._default_pvid}

    def restore_pvid_10(self) -> dict:
        """失败恢复：显式恢复默认 VLAN 10 并清掉悬挂事务。"""
        with self._lock:
            old = self._default_pvid
            self._prepared_pvid = None
            self._default_pvid = DEFAULT_PVID
            self._config_generation += 1
            self._log("rx", f"cfg-{uuid.uuid4().hex[:8]}", False, None, None,
                      "", note=f"改配失败恢复: PVID {old} -> {DEFAULT_PVID}")
            return {"name": self.name, "default_vlan": self._default_pvid}

    def reset(self, clear_logs: bool = True, release_held: bool = True) -> dict:
        """演练重置：恢复初始配置，可选清空日志与暂扣队列。"""
        with self._lock:
            if release_held:
                self.release_held(discard=True)
            self._default_pvid = DEFAULT_PVID
            self._prepared_pvid = None
            self._hold_untagged = False
            self._hold_all = False
            self._config_generation = 0
            # VLAN30 冗余状态一并复位
            self._v30_tx_seq = itertools.count(1)
            self._v30_window.reset()
            self._drop_next = {1: False, 2: False}
            self._stash_next = {1: False, 2: False}
            self._link_rx = {1: 0, 2: 0}
            self._stashed.clear()
            self._v30_registry.clear()
            if clear_logs:
                self._logs.clear()
            self._tx_count = 0
            self._rx_count = 0
            return self.snapshot()
