"""FastAPI 应用：/docs 操作面板 + 两交换机改配协调器。

每个容器运行本应用的一个实例（A 或 B，由环境变量 SWITCH_NAME 决定）。
对 /docs 的用户来说两端接口完全一致：选择 sender=A|B 即可指定由哪一端发帧，
非本端的请求由协调器 HTTP 转发到对端，对端再通过 UDP 把真实以太网帧发回来。
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException

from .models import (
    FrameLogEntry,
    HeldFrameInfo,
    HoldRequest,
    LinkActionRequest,
    ReconfigureRequest,
    ReconfigureResult,
    ReleaseRequest,
    SendFrameRequest,
    StashReleaseRequest,
    SwitchConfig,
    V30FrameRecord,
    V30Status,
)
from .switch import DEFAULT_PVID, LINKS, REDUNDANT_VLAN, ReconfigureRejected, SwitchEngine

NAME = os.environ.get("SWITCH_NAME", "A").upper()
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8000"))
UDP_HOST = os.environ.get("UDP_HOST", "0.0.0.0")
UDP_PORT = int(os.environ.get("UDP_PORT", "9000"))
UDP_PORT_2 = int(os.environ.get("UDP_PORT_2", str(UDP_PORT + 1)))
PEER_HTTP_URL = os.environ.get("PEER_HTTP_URL", "http://switch-b:8000")
PEER_UDP_HOST = os.environ.get("PEER_UDP_HOST", "switch-b")
PEER_UDP_PORT = int(os.environ.get("PEER_UDP_PORT", "9000"))
PEER_UDP_PORT_2 = int(os.environ.get("PEER_UDP_PORT_2", str(PEER_UDP_PORT + 1)))

engine = SwitchEngine(
    name=NAME,
    udp_host=UDP_HOST,
    udp_port=UDP_PORT,
    peer_udp_host=PEER_UDP_HOST,
    peer_udp_port=PEER_UDP_PORT,
    udp_port_2=UDP_PORT_2,
    peer_udp_port_2=PEER_UDP_PORT_2,
)
client: httpx.AsyncClient | None = None
HTTP_TIMEOUT = httpx.Timeout(8.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global client
    await engine.start_udp()
    client = httpx.AsyncClient(base_url=PEER_HTTP_URL, timeout=HTTP_TIMEOUT)
    yield
    if client:
        await client.aclose()
    await engine.stop_udp()


app = FastAPI(
    title=f"VLAN PVID 迁移演练 — 交换机 {NAME}",
    description=(
        "机房互联口默认 VLAN 10 → 20 的本地演练。两端各跑一个实例，"
        "通过 UDP 互发真实 802.1Q/无标签以太网帧，支持在途帧暂扣与两阶段改配。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


def _peer(path: str) -> str:
    return f"{PEER_HTTP_URL.rstrip('/')}{path}"


# ---------------------------------------------------------------- 概览

@app.get("/", tags=["0-概览"])
async def overview() -> dict:
    return {
        "switch": NAME,
        "docs": f"http://localhost:{HTTP_PORT}/docs",
        "endpoints": [
            "POST /send-frame        选择发送端 A/B 与 VLAN(10/20/30/无标签)；VLAN30 自动双路实发",
            "POST /hold              开启在途帧暂扣（默认仅无标签帧）",
            "POST /held/release      放行/丢弃暂扣帧",
            "GET  /held              查看暂扣队列",
            "POST /reconfigure       两阶段修改两端默认 VLAN（可注入拒绝）",
            "POST /restore           失败恢复：两端 PVID 强制回到 10",
            "GET  /config            查本端配置",
            "GET  /config/peer       查对端配置",
            "GET  /frames            查本端每帧日志（含实收 VLAN、链路、VLAN30 序号）",
            "GET  /frames/peer       查对端每帧日志",
            "POST /reset             演练重置（两端恢复初始状态）",
            "--- VLAN30 双路冗余（关键 VLAN 保活）---",
            "POST /v30/link/drop-next       某条链路下一份 VLAN30 副本直接丢掉",
            "POST /v30/link/stash-next      某条链路下一份 VLAN30 副本暂存（可手动发出）",
            "POST /v30/link/disarm          取消某条链路已挂的丢包/暂存开关",
            "GET  /v30/stash                查暂存队列",
            "POST /v30/stash/release        手动发出暂存副本（重新过序号窗口）",
            "GET  /v30/status               查序号窗口与两链路状态",
            "GET  /v30/seq/{v30_seq}        按序号查两路实收与实际交付",
        ],
    }


# ---------------------------------------------------------------- 发帧

@app.post("/send-frame", tags=["1-数据面-发帧"], response_model=FrameLogEntry)
async def send_frame(req: SendFrameRequest) -> dict:
    """选择发送端和 VLAN 发送一帧。vlan 留空 = 无标签帧。

    VLAN 30 带标签帧会在发送端自动复制到 link1/link2 两条本地 UDP 链路实发
    （同一帧、同一方向序号 v30_seq）；VLAN 10/20 与无标签帧仍只走原链路 link1。
    """
    if req.sender != NAME:
        # 转发给对端，由对端的 UDP socket 实发
        try:
            payload = req.model_dump(mode="json")
            r = await client.post(_peer("/internal/send"), json=payload)
            r.raise_for_status()
            return r.json()
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"转发对端 {req.sender} 失败: {exc}") from exc
    return engine.send_frame(
        vid=None if req.vlan is None else int(req.vlan),
        text=req.text,
    )


# ---------------------------------------------------------------- 暂扣

@app.post("/hold", tags=["2-数据面-暂扣"], response_model=SwitchConfig)
async def hold(req: HoldRequest) -> dict:
    """开启本端暂扣（对端的暂扣由对端自己的 /hold 控制；可通过 /hold/peer）。"""
    return engine.set_hold(req.tagged_too)


@app.post("/hold/peer", tags=["2-数据面-暂扣"])
async def hold_peer(req: HoldRequest) -> dict:
    try:
        r = await client.post(_peer("/hold"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端暂扣设置失败: {exc}") from exc


@app.post("/hold/off", tags=["2-数据面-暂扣"], response_model=SwitchConfig)
async def hold_off() -> dict:
    return engine.clear_hold()


@app.post("/hold/off/peer", tags=["2-数据面-暂扣"])
async def hold_off_peer() -> dict:
    try:
        r = await client.post(_peer("/hold/off"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端关闭暂扣失败: {exc}") from exc


@app.get("/held", tags=["2-数据面-暂扣"], response_model=list[HeldFrameInfo])
async def held_list() -> list[dict]:
    return engine.list_held()


@app.get("/held/peer", tags=["2-数据面-暂扣"], response_model=list[HeldFrameInfo])
async def held_list_peer() -> list[dict]:
    try:
        r = await client.get(_peer("/held"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端暂扣队列失败: {exc}") from exc


@app.post("/held/release", tags=["2-数据面-暂扣"])
async def held_release(req: ReleaseRequest) -> dict:
    released = engine.release_held(discard=req.discard)
    return {
        "switch": NAME,
        "action": "discard" if req.discard else "deliver",
        "count": len(released),
        "entries": released,
    }


@app.post("/held/release/peer", tags=["2-数据面-暂扣"])
async def held_release_peer(req: ReleaseRequest) -> dict:
    try:
        r = await client.post(_peer("/held/release"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端放行暂扣帧失败: {exc}") from exc


# ---------------------------------------------------------------- 改配

@app.post("/reconfigure", tags=["3-控制面-改配"], response_model=ReconfigureResult)
async def reconfigure(req: ReconfigureRequest) -> ReconfigureResult:
    """两阶段把两端默认 VLAN 改为 new_pvid；任一端拒绝则整体回滚。"""
    logs: list[str] = []
    prepared: dict[str, int] = {}
    target = int(req.new_pvid)

    async def prepare_remote() -> dict:
        r = await client.post(
            _peer("/internal/prepare"),
            json={"new_pvid": target, "reject": req.reject_at == engine.peer_name},
        )
        if r.status_code == 409:
            raise ReconfigureRejected(r.json()["detail"])
        r.raise_for_status()
        return r.json()

    # ---- 阶段 1：prepare 两端 ----
    try:
        local_prep = engine.prepare(target, reject=(req.reject_at == NAME))
        prepared[NAME] = local_prep["prepared_pvid"]
        logs.append(f"[prepare] 交换机 {NAME} 预备 PVID -> {target}")
    except ReconfigureRejected as exc:
        engine.abort()
        logs.append(f"[prepare] {exc}")
        await _rollback(logs)
        return ReconfigureResult(
            success=False, phase="prepare", prepared=prepared,
            final_default_vlans=await _both_pvids(),
            detail=f"本端 {NAME} 拒绝改配，已回滚，两端恢复 PVID={DEFAULT_PVID}",
            logs=logs,
        )

    try:
        remote_prep = await prepare_remote()
        prepared[engine.peer_name] = remote_prep["prepared_pvid"]
        logs.append(f"[prepare] 交换机 {engine.peer_name} 预备 PVID -> {target}")
    except ReconfigureRejected as exc:
        logs.append(f"[prepare] {exc}")
        engine.abort()
        await _rollback(logs)
        return ReconfigureResult(
            success=False, phase="prepare", prepared=prepared,
            final_default_vlans=await _both_pvids(),
            detail=f"对端 {engine.peer_name} 拒绝改配，已回滚，两端恢复 PVID={DEFAULT_PVID}",
            logs=logs,
        )
    except httpx.HTTPError as exc:
        logs.append(f"[prepare] 对端不可达: {exc}")
        engine.abort()
        await _rollback(logs)
        return ReconfigureResult(
            success=False, phase="prepare", prepared=prepared,
            final_default_vlans=await _both_pvids(),
            detail="对端不可达，本端取消事务并恢复 PVID=10",
            logs=logs,
        )

    # ---- 阶段 2：commit 两端 ----
    try:
        engine.commit()
        logs.append(f"[commit] 交换机 {NAME} PVID 已提交为 {target}")
        r = await client.post(_peer("/internal/commit"))
        r.raise_for_status()
        logs.append(f"[commit] 交换机 {engine.peer_name} PVID 已提交为 {target}")
    except httpx.HTTPError as exc:
        logs.append(f"[commit] 对端提交失败: {exc}；触发恢复")
        await _rollback(logs)
        return ReconfigureResult(
            success=False, phase="commit", prepared=prepared,
            final_default_vlans=await _both_pvids(),
            detail="提交阶段异常，两端恢复 PVID=10",
            logs=logs,
        )

    return ReconfigureResult(
        success=True, phase="committed", prepared=prepared,
        final_default_vlans=await _both_pvids(),
        detail=f"两端默认 VLAN 已切换为 {target}；VLAN 10/20/30 带标签帧继续放行",
        logs=logs,
    )


async def _rollback(logs: list[str]) -> None:
    """两端都恢复默认 VLAN 10。"""
    engine.restore_pvid_10()
    logs.append(f"[rollback] 交换机 {NAME} 恢复 PVID={DEFAULT_PVID}")
    try:
        r = await client.post(_peer("/internal/restore"))
        r.raise_for_status()
        logs.append(f"[rollback] 交换机 {engine.peer_name} 恢复 PVID={DEFAULT_PVID}")
    except httpx.HTTPError as exc:
        logs.append(f"[rollback] 对端恢复失败: {exc}（请手动 POST /restore）")


async def _both_pvids() -> dict[str, int]:
    pvids = {NAME: engine.snapshot()["default_vlan"]}
    try:
        r = await client.get(_peer("/config"))
        r.raise_for_status()
        pvids[engine.peer_name] = r.json()["default_vlan"]
    except httpx.HTTPError:
        pvids[engine.peer_name] = -1
    return pvids


@app.post("/restore", tags=["3-控制面-改配"])
async def restore() -> dict:
    """显式失败恢复：两端 PVID 强制回到 10。"""
    local = engine.restore_pvid_10()
    peer = None
    error = None
    try:
        r = await client.post(_peer("/internal/restore"))
        r.raise_for_status()
        peer = r.json()
    except httpx.HTTPError as exc:
        error = str(exc)
    return {"local": local, "peer": peer, "peer_error": error}


# ---------------------------------------------------------------- 查询

@app.get("/config", tags=["4-查询"], response_model=SwitchConfig)
async def config() -> dict:
    return engine.snapshot()


@app.get("/config/peer", tags=["4-查询"], response_model=SwitchConfig)
async def config_peer() -> dict:
    try:
        r = await client.get(_peer("/config"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端配置失败: {exc}") from exc


@app.get("/frames", tags=["4-查询"], response_model=list[FrameLogEntry])
async def frames_log() -> list[dict]:
    return engine.get_logs()


@app.get("/frames/peer", tags=["4-查询"], response_model=list[FrameLogEntry])
async def frames_log_peer() -> list[dict]:
    try:
        r = await client.get(_peer("/frames"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端日志失败: {exc}") from exc


# ---------------------------------------------------------------- VLAN30 双路冗余

def _link_of(req: LinkActionRequest) -> int:
    return int(req.link)


@app.post("/v30/link/drop-next", tags=["6-VLAN30双路冗余"], response_model=V30Status)
async def v30_drop_next(req: LinkActionRequest) -> dict:
    """让本端指定链路的**下一份** VLAN30 副本在入序号窗口前直接丢掉（仅一次）。"""
    return engine.arm_drop_next(_link_of(req))


@app.post("/v30/link/drop-next/peer", tags=["6-VLAN30双路冗余"], response_model=V30Status)
async def v30_drop_next_peer(req: LinkActionRequest) -> dict:
    try:
        r = await client.post(_peer("/v30/link/drop-next"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端丢包注入失败: {exc}") from exc


@app.post("/v30/link/stash-next", tags=["6-VLAN30双路冗余"], response_model=V30Status)
async def v30_stash_next(req: LinkActionRequest) -> dict:
    """让本端指定链路的**下一份** VLAN30 副本暂存（不进序号窗口），等待手动发出。"""
    return engine.arm_stash_next(_link_of(req))


@app.post("/v30/link/stash-next/peer", tags=["6-VLAN30双路冗余"], response_model=V30Status)
async def v30_stash_next_peer(req: LinkActionRequest) -> dict:
    try:
        r = await client.post(_peer("/v30/link/stash-next"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端暂存注入失败: {exc}") from exc


@app.post("/v30/link/disarm", tags=["6-VLAN30双路冗余"], response_model=V30Status)
async def v30_disarm(req: LinkActionRequest) -> dict:
    """取消本端指定链路已挂起的丢包/暂存开关。"""
    return engine.disarm_link(_link_of(req))


@app.post("/v30/link/disarm/peer", tags=["6-VLAN30双路冗余"], response_model=V30Status)
async def v30_disarm_peer(req: LinkActionRequest) -> dict:
    try:
        r = await client.post(_peer("/v30/link/disarm"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端取消注入失败: {exc}") from exc


@app.get("/v30/stash", tags=["6-VLAN30双路冗余"])
async def v30_stash_list() -> dict:
    return {"switch": NAME, "stashed": engine.list_stashed()}


@app.get("/v30/stash/peer", tags=["6-VLAN30双路冗余"])
async def v30_stash_list_peer() -> dict:
    try:
        r = await client.get(_peer("/v30/stash"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端暂存队列失败: {exc}") from exc


@app.post("/v30/stash/release", tags=["6-VLAN30双路冗余"])
async def v30_stash_release(req: StashReleaseRequest) -> dict:
    """手动发出暂存副本；副本重新进入序号窗口判定（重复/落窗丢弃，窗内晚到受理）。"""
    return engine.release_stashed(None if req.link is None else int(req.link))


@app.post("/v30/stash/release/peer", tags=["6-VLAN30双路冗余"])
async def v30_stash_release_peer(req: StashReleaseRequest) -> dict:
    try:
        r = await client.post(_peer("/v30/stash/release"), json=req.model_dump())
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"对端暂存放行失败: {exc}") from exc


@app.get("/v30/status", tags=["6-VLAN30双路冗余"], response_model=V30Status)
async def v30_status() -> dict:
    """查本端收方向的序号窗口（最大已受理序号、64 位窗口）与两链路注入/计数状态。"""
    return engine.v30_status()


@app.get("/v30/status/peer", tags=["6-VLAN30双路冗余"], response_model=V30Status)
async def v30_status_peer() -> dict:
    try:
        r = await client.get(_peer("/v30/status"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端冗余状态失败: {exc}") from exc


@app.get("/v30/seq", tags=["6-VLAN30双路冗余"])
async def v30_list_seq() -> dict:
    """列出本端当前仍在追踪的 VLAN30 方向序号（受 64 位窗口约束）。"""
    return {"switch": NAME, "redundant_vlan": REDUNDANT_VLAN,
            "links": list(LINKS), "tracked_seqs": engine.v30_list_seqs()}


@app.get("/v30/seq/peer", tags=["6-VLAN30双路冗余"])
async def v30_list_seq_peer() -> dict:
    try:
        r = await client.get(_peer("/v30/seq"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端序号列表失败: {exc}") from exc


@app.get("/v30/seq/{v30_seq}", tags=["6-VLAN30双路冗余"], response_model=V30FrameRecord)
async def v30_get_seq(v30_seq: int) -> dict:
    """按序号查两路实收事件（copies 中每条带 link）与实际交付 VLAN/暂扣状态。"""
    if v30_seq < 1:
        raise HTTPException(400, "v30_seq 必须 >= 1")
    return engine.v30_get_seq(v30_seq)


@app.get("/v30/seq/peer/{v30_seq}", tags=["6-VLAN30双路冗余"], response_model=V30FrameRecord)
async def v30_get_seq_peer(v30_seq: int) -> dict:
    try:
        r = await client.get(_peer(f"/v30/seq/{v30_seq}"))
        r.raise_for_status()
        return r.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"查询对端序号记录失败: {exc}") from exc


# ---------------------------------------------------------------- 重置

@app.post("/reset", tags=["5-演练控制"])
async def reset(clear_logs: bool = True) -> dict:
    local = engine.reset(clear_logs=clear_logs, release_held=True)
    peer = None
    error = None
    try:
        r = await client.post(
            _peer("/internal/reset"), params={"clear_logs": clear_logs}
        )
        r.raise_for_status()
        peer = r.json()
    except httpx.HTTPError as exc:
        error = str(exc)
    return {"local": local, "peer": peer, "peer_error": error}


# ---------------------------------------------------------------- 内部端点（供对端协调器调用）

@app.post("/internal/send", include_in_schema=False, response_model=FrameLogEntry)
async def internal_send(req: SendFrameRequest) -> dict:
    if req.sender != NAME:
        raise HTTPException(400, f"本端是 {NAME}，不能以 {req.sender} 身份发帧")
    return engine.send_frame(
        vid=None if req.vlan is None else int(req.vlan),
        text=req.text,
    )


@app.post("/internal/prepare", include_in_schema=False)
async def internal_prepare(payload: dict) -> dict:
    try:
        return engine.prepare(int(payload["new_pvid"]), reject=bool(payload.get("reject")))
    except ReconfigureRejected as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/internal/commit", include_in_schema=False)
async def internal_commit() -> dict:
    try:
        return engine.commit()
    except RuntimeError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.post("/internal/abort", include_in_schema=False)
async def internal_abort() -> dict:
    return engine.abort()


@app.post("/internal/restore", include_in_schema=False)
async def internal_restore() -> dict:
    return engine.restore_pvid_10()


@app.post("/internal/reset", include_in_schema=False)
async def internal_reset(clear_logs: bool = True) -> dict:
    return engine.reset(clear_logs=clear_logs, release_held=True)
