from __future__ import annotations

import asyncio
import contextlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from arimms_dp.runtime.envelope import Envelope, EventEnvelope, dlq_subject, event_subject


class PermanentTaskError(Exception):
    """Raised when a task cannot succeed on retry and must move straight to DP_DLQ."""


@dataclass
class TaskOutcome:
    manifest_dir: str = ""


@dataclass
class WorkerConfig:
    consumer_name: str
    stream_name: str = "DP_TASKS"
    ack_wait_s: float = 120.0
    max_deliver: int = 6
    nak_delay_s: float = 5.0
    poll_wait_s: float = 0.5


async def _heartbeat_loop(msg: Any, interval_s: float, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
            break
        except asyncio.TimeoutError:
            try:
                await msg.in_progress()
            except Exception:
                # Best effort; if NATS connection dropped, worker will recover on redelivery.
                pass


class JetStreamWorker:
    """Async JetStream pull-consumer worker running sync DuckDB/Drain3 handlers in a thread
    while sending periodic InProgress() heartbeats on the asyncio loop.
    """

    def __init__(
        self,
        js: Any,
        cfg: WorkerConfig,
        handler: Callable[[Envelope], TaskOutcome],
    ) -> None:
        self.js = js
        self.cfg = cfg
        self.handler = handler

    async def process_message(self, msg: Any) -> None:
        try:
            raw = json.loads(msg.data.decode("utf-8"))
            env = Envelope.from_dict(raw)
        except Exception:
            await msg.term()
            return

        if env.not_before:
            nb = datetime.fromisoformat(env.not_before.replace("Z", "+00:00"))
            now = datetime.now(timezone.utc)
            if now < nb:
                delay = min((nb - now).total_seconds(), 30.0)
                await msg.nak(delay=max(delay, 0.05))
                return

        interval_s = max(self.cfg.ack_wait_s / 3.0, 0.03)
        stop_ev = asyncio.Event()
        hb_task = asyncio.create_task(_heartbeat_loop(msg, interval_s, stop_ev))
        try:
            outcome = await asyncio.to_thread(self.handler, env)
        except Exception as exc:
            stop_ev.set()
            with contextlib.suppress(Exception):
                await hb_task

            deliveries = 1
            try:
                meta = msg.metadata
                if meta is not None and getattr(meta, "num_delivered", None):
                    deliveries = int(meta.num_delivered)
            except Exception:
                pass

            if isinstance(exc, PermanentTaskError) or deliveries >= self.cfg.max_deliver:
                now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                dlq_rec = {
                    "envelope": env.to_dict(),
                    "error": str(exc),
                    "deliveries": deliveries,
                    "failed_at": now_str,
                }
                await self.js.publish(
                    dlq_subject(env.stage, env.subtype),
                    json.dumps(dlq_rec).encode("utf-8"),
                )
                fail_evt = EventEnvelope(
                    task_id=env.task_id,
                    stage=env.stage,
                    subtype=env.subtype,
                    outcome="failed",
                    run_id=env.run_id,
                    experiment_key=env.experiment_key,
                    error=str(exc),
                    at=now_str,
                )
                await self.js.publish(
                    event_subject(env.stage, env.subtype, "failed", env.run_id),
                    json.dumps(fail_evt.to_dict()).encode("utf-8"),
                )
                await msg.term()
                return

            await msg.nak(delay=self.cfg.nak_delay_s)
            return

        stop_ev.set()
        with contextlib.suppress(Exception):
            await hb_task

        ok_evt = EventEnvelope(
            task_id=env.task_id,
            stage=env.stage,
            subtype=env.subtype,
            outcome="completed",
            run_id=env.run_id,
            experiment_key=env.experiment_key,
            manifest_dir=outcome.manifest_dir,
        )
        await self.js.publish(
            event_subject(env.stage, env.subtype, "completed", env.run_id),
            json.dumps(ok_evt.to_dict()).encode("utf-8"),
        )
        await msg.ack()

    async def run(self, stop_event: asyncio.Event) -> None:
        sub = await self.js.pull_subscribe(
            subject="",
            durable=self.cfg.consumer_name,
            stream=self.cfg.stream_name,
        )
        try:
            info = await sub.consumer_info()
            if info and info.config:
                if info.config.ack_wait:
                    self.cfg.ack_wait_s = float(info.config.ack_wait)
                if info.config.max_deliver:
                    self.cfg.max_deliver = int(info.config.max_deliver)
        except Exception:
            pass

        while not stop_event.is_set():
            try:
                msgs = await sub.fetch(1, timeout=self.cfg.poll_wait_s)
            except TimeoutError:
                continue
            except asyncio.TimeoutError:
                continue
            for m in msgs:
                if stop_event.is_set():
                    break
                await self.process_message(m)
