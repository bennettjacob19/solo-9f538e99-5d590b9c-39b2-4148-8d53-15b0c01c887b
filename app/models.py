"""Pydantic 请求/响应模型。"""

from __future__ import annotations

from enum import Enum
from typing import Literal, Optional

from pydantic import BaseModel, Field


class VlanChoice(int, Enum):
    """允许在链路上带标签通行的 VLAN。"""

    v10 = 10
    v20 = 20
    v30 = 30


class LinkChoice(int, Enum):
    """VLAN 30 双路冗余的本地 UDP 链路编号。"""

    link1 = 1
    link2 = 2


class SendFrameRequest(BaseModel):
    sender: Literal["A", "B"] = Field(..., description="发送端：A 或 B")
    vlan: Optional[VlanChoice] = Field(
        default=None,
        description="选择 10/20/30 发 802.1Q 带标签帧；留空发无标签帧（按收端默认 VLAN 交付）",
    )
    text: str = Field(default="", max_length=256, description="载荷文本，便于在日志里辨认")


class ReconfigureRequest(BaseModel):
    new_pvid: int = Field(..., ge=1, le=4094, description="目标默认 VLAN（演练目标为 20）")
    reject_at: Optional[Literal["A", "B"]] = Field(
        default=None, description="故障注入：指定哪一端拒绝改配"
    )


class HoldRequest(BaseModel):
    tagged_too: bool = Field(
        default=False,
        description="默认只暂扣无标签帧（演练场景）；置 true 时带标签帧也暂扣",
    )


class ReleaseRequest(BaseModel):
    discard: bool = Field(default=False, description="true = 丢弃暂扣帧；false = 放行")


class FrameLogEntry(BaseModel):
    seq: int
    frame_id: str
    direction: Literal["tx", "rx"]
    sender: str
    receiver: str
    tagged: bool
    wire_vlan: Optional[int]
    delivered_vlan: Optional[int]
    text: str
    held: bool = False
    note: str = ""
    raw_len: int = 0
    raw_hex: str = ""
    timestamp: str
    # VLAN 30 双路冗余专用；普通帧恒为 None
    link: Optional[int] = Field(
        default=None, description="收/发该副本的本地 UDP 链路 1|2；非冗余帧为 null"
    )
    v30_seq: Optional[int] = Field(
        default=None, description="VLAN 30 方向独立递增序号；非 VLAN30 帧为 null"
    )


class HeldFrameInfo(BaseModel):
    frame_id: str
    sender: str
    accepted_vlan: int
    tagged: bool
    held_since: str
    text: str
    link: Optional[int] = None
    v30_seq: Optional[int] = None


class SwitchConfig(BaseModel):
    name: str
    default_vlan: int
    allowed_vlans: list[int]
    mac: str
    peer: str
    peer_mac: str = ""
    hold_untagged: bool
    hold_all: bool
    prepared_pvid: Optional[int] = None
    config_generation: int = 0
    held_count: int
    tx_count: int
    rx_count: int
    drill_ethertype: str = ""


class ReconfigureResult(BaseModel):
    success: bool
    phase: str
    prepared: dict[str, int]
    final_default_vlans: dict[str, int]
    detail: str
    logs: list[str]


# ------------------------------------------------- VLAN 30 双路冗余

class LinkActionRequest(BaseModel):
    link: LinkChoice = Field(..., description="操作的本地 UDP 链路：1 或 2")


class StashReleaseRequest(BaseModel):
    link: Optional[LinkChoice] = Field(
        default=None,
        description="只放行指定链路的暂存副本；留空则按先暂存先处理顺序放行全部",
    )


class V30CopyEvent(BaseModel):
    link: Optional[int] = Field(
        default=None, description="实发/实收副本的链路 1|2；本地暂存等非收包事件为 null"
    )
    event: str = Field(..., description="received/stashed/drop-armed/released/delivered/discarded")
    note: str = ""
    timestamp: str


class V30FrameRecord(BaseModel):
    v30_seq: int
    frame_id: str
    direction: Literal["rx"]
    text: str
    wire_vlan: int
    accepted: bool = Field(..., description="该序号是否已被受理（首份有效副本触发，仅一次）")
    delivered_vlan: Optional[int] = None
    held: bool = False
    tracked: bool = True
    copies: list[V30CopyEvent]


class V30LinkState(BaseModel):
    link: int
    rx_copy_count: int
    drop_next_armed: bool
    stash_next_armed: bool
    stashed_count: int


class V30Status(BaseModel):
    direction: Literal["rx"]
    window: dict
    links: list[V30LinkState]
    tracked_seqs: list[int]
