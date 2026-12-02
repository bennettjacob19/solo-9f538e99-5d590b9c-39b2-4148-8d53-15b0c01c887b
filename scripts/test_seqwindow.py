#!/usr/bin/env python3
"""SequenceWindow 单元测试：64 位窗口边界、重复丢弃、窗内晚到受理。

不依赖网络与第三方库，直接：
  python3 scripts/test_seqwindow.py
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.seqwindow import (  # noqa: E402
    ACCEPT,
    DUPLICATE,
    OUT_OF_WINDOW,
    WINDOW_SIZE,
    SequenceWindow,
)

failures: list[str] = []


def check(cond: bool, msg: str) -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {msg}")
    if not cond:
        failures.append(msg)


def main() -> int:
    w = SequenceWindow()

    # 1. 首帧受理（任意正序号）
    check(w.consider(5) == ACCEPT, "首帧 seq=5 受理")
    check(w.max_accepted == 5 and w.window_low == 5 - 63,
          "首帧后窗口为 [max-63, max]")

    # 2. 重复副本丢弃
    check(w.consider(5) == DUPLICATE, "同一序号重复副本判定 duplicate")
    check(w.consider(5) == DUPLICATE, "再次重复仍 duplicate")

    # 3. 窗内晚到（从未受理的位置）也要受理
    check(w.consider(3) == ACCEPT, "窗内更小但未受理的 seq=3 晚到仍受理")
    check(w.contains(3) and w.contains(5), "seq=3/5 都在受理集合中")

    # 4. 落窗旧帧丢弃：max=5 时下界为负数，先把 max 推到 100
    for s in range(6, 101):
        check(w.consider(s) == ACCEPT, f"推进窗口 seq={s} 受理")
    check(w.max_accepted == 100 and w.window_low == 37,
          "max=100 时窗口下界 = 100-63 = 37")
    check(w.consider(36) == OUT_OF_WINDOW, "seq=36 落窗（< 37），丢弃")
    check(w.consider(37) == DUPLICATE, "seq=37 在窗口下界但已受理，重复副本丢弃")
    check(w.consider(5) == OUT_OF_WINDOW, "很早的 seq=5 已落窗，丢弃")

    # 5. 窗口只记录 64 个位置（此刻 max=100，窗口 [37,100] 且全部填满）
    snap = w.snapshot()
    check(len(snap["accepted"]) == WINDOW_SIZE,
          f"受理集合恰为 {WINDOW_SIZE} 个位置（实际 {len(snap['accepted'])}）")
    check(snap["accepted"][0] == 37 and snap["accepted"][-1] == 100,
          "受理集合恰为窗口 [37, 100] 内的位置")
    check(36 not in snap["accepted"], "窗外位置 36 不在集合中")

    # 制造一个窗内空缺：100 已受理，再跳到 102，使 101 成为窗内从未受理的位置
    check(w.consider(102) == ACCEPT, "跳到 seq=102，max 推进到 102")
    check(w.consider(101) == ACCEPT, "窗内空缺 seq=101 晚到仍受理")
    check(w.consider(101) == DUPLICATE, "seq=101 重复副本丢弃")
    check(w.consider(37) == OUT_OF_WINDOW,
          "窗口推进后 seq=37 落窗（新下界 39），丢弃")
    check(len(w.snapshot()["accepted"]) <= WINDOW_SIZE,
          "滑动后受理集合仍不超过 64 个位置")

    # 6. 跳跃推进：直接收到 200，旧窗口整体淘汰
    check(w.consider(200) == ACCEPT, "跳跃新序号 seq=200 受理并推进窗口")
    check(w.window_low == 137 and w.max_accepted == 200, "新窗口为 [137, 200]")
    check(w.consider(100) == OUT_OF_WINDOW, "原 max=100 现在落窗丢弃")
    check(w.accepted_snapshot() == [200],
          "跳跃后旧受理位置全部低于新下界，集合只剩 {200}")

    # 7. reset
    w.reset()
    check(w.max_accepted is None and w.window_low is None
          and w.accepted_snapshot() == [], "reset 后窗口清空")
    check(w.consider(1) == ACCEPT, "reset 后重新从 seq=1 开始受理")

    # 8. 非法序号
    for bad in (0, -1, "1", None):
        try:
            w.consider(bad)  # type: ignore[arg-type]
            check(False, f"非法序号 {bad!r} 应报错")
        except (ValueError, TypeError):
            check(True, f"非法序号 {bad!r} 正确报错")

    print(f"\n{'全部通过' if not failures else f'{len(failures)} 项失败'}")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
