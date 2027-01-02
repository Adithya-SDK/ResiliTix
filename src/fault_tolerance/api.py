"""Fault-control routes for the isolated development cluster."""

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict

from src.fault_tolerance.controller import FaultController


class FaultRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class BlockRequest(FaultRequest):
    src: str
    dst: str


class PartitionRequest(FaultRequest):
    group_a: list[str]
    group_b: list[str]


class DropRequest(BlockRequest):
    probability: float


class DelayRequest(BlockRequest):
    seconds: float


def create_fault_router(controller: FaultController):
    router = APIRouter(prefix="/fault", tags=["fault-control"])

    def apply(action, *args):
        try:
            action(*args)
        except (ValueError, OverflowError) as exc:
            raise HTTPException(
                status_code=422, detail=str(exc)
            ) from exc

        return {"ok": True}

    @router.post("/block")
    def block(body: BlockRequest):
        return apply(controller.block, body.src, body.dst)

    @router.post("/partition")
    def partition(body: PartitionRequest):
        return apply(
            controller.partition, body.group_a, body.group_b
        )

    @router.post("/drop")
    def drop(body: DropRequest):
        return apply(
            controller.drop, body.src, body.dst,
            body.probability
        )

    @router.post("/delay")
    def delay(body: DelayRequest):
        return apply(
            controller.delay, body.src, body.dst,
            body.seconds
        )

    @router.post("/heal")
    def heal():
        return apply(controller.heal)

    @router.get("/status")
    def status():
        return controller.status()

    return router
