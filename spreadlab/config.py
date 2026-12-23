import math
import random
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field, model_validator


class Algorithm(StrEnum):
    UNICAST = "unicast"
    MULTICAST = "multicast"
    FLOODING = "flooding"
    GOSSIP_PUSH = "gossip_push"
    GOSSIP_PUSH_PULL = "gossip_push_pull"


class RunConfig(BaseModel):
    algorithm: Algorithm = Algorithm.GOSSIP_PUSH
    node_count: int = Field(default=200, ge=2, le=500)
    source_id: int = Field(default=0, ge=0)
    recipient_ids: list[int] | None = None
    loss_rate: float = Field(default=0, ge=0, le=1)
    failure_rate: float = Field(default=0, ge=0, le=0.9)
    delay_min_ms: float = Field(default=20, ge=0, le=2000)
    delay_max_ms: float = Field(default=80, ge=0, le=2000)
    send_rate: float = Field(default=100, ge=1, le=10000)
    gossip_interval_ms: float = Field(default=200, ge=10, le=10000)
    fanout: int = Field(default=3, ge=1, le=100)
    tree_fanout: int = Field(default=4, ge=1, le=20)
    duration_s: float = Field(default=10, ge=0.2, le=300)
    seed: int = Field(default=1, ge=0, le=2**31 - 1)

    @model_validator(mode="after")
    def check_consistency(self):
        if self.source_id >= self.node_count:
            raise ValueError("source_id must be less than node_count")
        if self.delay_min_ms > self.delay_max_ms:
            raise ValueError("delay_min_ms must not exceed delay_max_ms")
        if self.recipient_ids is not None:
            if self.algorithm != Algorithm.MULTICAST:
                raise ValueError("recipient_ids is supported only for multicast")
            if not self.recipient_ids or len(set(self.recipient_ids)) != len(self.recipient_ids):
                raise ValueError("recipient_ids must be nonempty and unique")
            if any(i < 0 or i >= self.node_count or i == self.source_id for i in self.recipient_ids):
                raise ValueError("recipient_ids must name participants other than the source")
        return self

    def targets(self) -> list[int]:
        if self.recipient_ids is not None:
            return sorted(self.recipient_ids)
        return [i for i in range(self.node_count) if i != self.source_id]

    def failed_nodes(self) -> list[int]:
        candidates = [i for i in range(self.node_count) if i != self.source_id]
        count = math.floor(self.failure_rate * len(candidates))
        return sorted(random.Random(self.seed).sample(candidates, count))


class SeriesRequest(BaseModel):
    profile: Literal["quick", "full"] = "quick"
    base: RunConfig = Field(default_factory=RunConfig)
    repeats: int | None = Field(default=None, ge=1, le=30)

    @property
    def repeat_count(self) -> int:
        return self.repeats if self.repeats is not None else (3 if self.profile == "quick" else 30)


def build_conditions(base: RunConfig) -> list[tuple[str, RunConfig]]:
    # One common baseline, followed by one-factor-at-a-time changes.
    baseline = base.model_copy(update={"loss_rate": 0.0, "failure_rate": 0.0, "recipient_ids": None})
    n = baseline.node_count
    conditions = [("baseline", baseline)]
    for size in sorted({max(2, n // 2), max(2, 3 * n // 4)} - {n}):
        config = baseline.model_copy(update={"node_count": size, "source_id": 0})
        conditions.append((f"nodes={size}", config))
    for loss in (0.1, 0.3):
        conditions.append((f"loss={loss}", baseline.model_copy(update={"loss_rate": loss})))
    for failure in (0.1, 0.3):
        conditions.append((f"failure={failure}", baseline.model_copy(update={"failure_rate": failure})))
    return conditions
