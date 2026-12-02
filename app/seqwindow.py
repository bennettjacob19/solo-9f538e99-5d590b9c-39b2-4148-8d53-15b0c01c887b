"""VLAN 30 双路冗余的接收序号窗口。

规则（与需求逐条对应）
--------------------
- 各方向独立递增编号，收端为每个方向维护一个窗口。
- 窗口恒为 **以最大已受理序号结尾的 64 个位置**：[max-63, max]。
- 窗内从未受理的帧晚到也要受理；重复副本丢弃；落窗旧帧（seq < max-63）丢弃。
- 只记录窗口内的受理位置，max 前进时自动清理窗外位置，内存有界。
"""

from __future__ import annotations

import threading

WINDOW_SIZE = 64

# consider() 的三种判定结果
ACCEPT = "accepted"
DUPLICATE = "duplicate"
OUT_OF_WINDOW = "out_of_window"


class SequenceWindow:
    def __init__(self, size: int = WINDOW_SIZE):
        self._size = size
        self._lock = threading.Lock()
        self._max_accepted: int | None = None
        self._accepted: set[int] = set()

    def consider(self, seq: int) -> str:
        """判定一份副本是否受理，并在受理时推进窗口。线程安全。"""
        if not isinstance(seq, int) or seq < 1:
            raise ValueError(f"非法序号: {seq!r}")
        with self._lock:
            if self._max_accepted is None:
                self._max_accepted = seq
                self._accepted.add(seq)
                return ACCEPT
            low = self._max_accepted - self._size + 1
            if seq < low:
                return OUT_OF_WINDOW
            if seq in self._accepted:
                return DUPLICATE
            # 窗内未受理位置（含比 max 更大的新序号）→ 受理并推进窗口
            if seq > self._max_accepted:
                self._max_accepted = seq
                low = self._max_accepted - self._size + 1
            self._accepted.add(seq)
            self._accepted = {s for s in self._accepted if s >= low}
            return ACCEPT

    def reset(self) -> None:
        with self._lock:
            self._max_accepted = None
            self._accepted.clear()

    @property
    def max_accepted(self) -> int | None:
        with self._lock:
            return self._max_accepted

    @property
    def window_low(self) -> int | None:
        """当前窗口下界（含）；尚未受理任何帧时为 None。"""
        with self._lock:
            if self._max_accepted is None:
                return None
            return self._max_accepted - self._size + 1

    def contains(self, seq: int) -> bool:
        with self._lock:
            return seq in self._accepted

    def accepted_snapshot(self) -> list[int]:
        with self._lock:
            return sorted(self._accepted)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "size": self._size,
                "max_accepted": self._max_accepted,
                "window_low": (None if self._max_accepted is None
                               else self._max_accepted - self._size + 1),
                "accepted": sorted(self._accepted),
            }
