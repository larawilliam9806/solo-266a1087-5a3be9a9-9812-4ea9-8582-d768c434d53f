"""请求/响应模型与 MAC 归一化。"""

from __future__ import annotations

import re
from datetime import datetime, timezone

from pydantic import BaseModel, Field, field_validator

_MAC_HEX = re.compile(r"^[0-9a-fA-F]{12}$")
_MAC_SEP = re.compile(r"[:.\-\s]")


def normalize_mac(raw: str) -> str:
    """接受 aa:bb:cc:dd:ee:ff / aa-bb-cc-dd-ee-ff / aabb.ccdd.eeff / aabbccddeeff，
    统一归一化为小写冒号格式。"""
    s = _MAC_SEP.sub("", raw.strip())
    if not _MAC_HEX.match(s):
        raise ValueError(f"非法 MAC 地址: {raw!r}")
    h = s.lower()
    return ":".join(h[i : i + 2] for i in range(0, 12, 2))


class MacEntryIn(BaseModel):
    vlan: int = Field(ge=1, le=4094)
    mac: str
    port: str = Field(min_length=1, max_length=128)

    @field_validator("mac")
    @classmethod
    def _norm(cls, v: str) -> str:
        return normalize_mac(v)

    @field_validator("port")
    @classmethod
    def _strip(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("端口名不能为空")
        return v


class MacTableIn(BaseModel):
    """轮询器上报的一台交换机的完整 MAC 表。"""

    round: int = Field(ge=0, description="轮次号，只有更高轮次才会换表")
    collected_at: datetime = Field(description="采集时刻（ISO-8601 或 epoch 秒）")
    entries: list[MacEntryIn] = Field(default_factory=list)

    @field_validator("collected_at")
    @classmethod
    def _assume_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v

    def collected_epoch(self) -> float:
        return self.collected_at.timestamp()


class PortRef(BaseModel):
    switch_id: str = Field(min_length=1, max_length=128)
    port: str = Field(min_length=1, max_length=128)

    @field_validator("switch_id", "port")
    @classmethod
    def _strip(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("不能为空")
        return v


class InterconnectIn(BaseModel):
    """整批替换后的互联口清单（全量）。"""

    ports: list[PortRef] = Field(default_factory=list)
