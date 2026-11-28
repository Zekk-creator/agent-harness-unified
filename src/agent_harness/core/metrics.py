"""Minimal in-process Prometheus metrics registry (no external dependency)."""

from __future__ import annotations

import math
import threading
from collections import defaultdict
from typing import Any

DEFAULT_BUCKETS = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
    30.0,
    60.0,
)

_HELP = {
    "harness_http_requests_total": "Total HTTP requests.",
    "harness_auth_failures_total": "Authentication failures by method.",
    "harness_approvals_total": "Approval requests/decisions by status.",
    "harness_http_request_duration_seconds": "HTTP request duration in seconds.",
    "harness_runs_total": "Total agent runs by terminal status.",
    "harness_run_duration_seconds": "Agent run wall-clock duration in seconds.",
    "harness_llm_tokens_total": "LLM tokens consumed.",
    "harness_tool_calls_total": "Tool calls by tool and outcome.",
    "harness_tool_duration_seconds": "Tool execution duration in seconds.",
    "harness_quota_rejections_total": "Rejected requests due to tenant quota.",
    "harness_worker_claims_total": "Runs claimed by background workers.",
    "harness_idempotency_replays_total": "Idempotent run replays.",
}


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _labels_key(labels: dict[str, str] | None) -> tuple[tuple[str, str], ...]:
    return tuple(sorted((str(k), str(v)) for k, v in (labels or {}).items()))


def _format_value(value: float) -> str:
    if math.isinf(value):
        return "+Inf" if value > 0 else "-Inf"
    if float(value).is_integer():
        return str(int(value))
    return repr(float(value))


class MetricsRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = defaultdict(float)
        self._histograms: dict[
            tuple[str, tuple[tuple[str, str], ...]],
            dict[str, Any],
        ] = {}

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()
            self._histograms.clear()

    def inc(
        self,
        name: str,
        labels: dict[str, str] | None = None,
        amount: float = 1.0,
    ) -> None:
        with self._lock:
            self._counters[(name, _labels_key(labels))] += amount

    def observe(
        self,
        name: str,
        value: float,
        labels: dict[str, str] | None = None,
        buckets: tuple[float, ...] = DEFAULT_BUCKETS,
    ) -> None:
        key = (name, _labels_key(labels))
        with self._lock:
            state = self._histograms.get(key)
            if state is None:
                state = {"buckets": buckets, "counts": [0] * len(buckets), "sum": 0.0, "count": 0}
                self._histograms[key] = state
            state["sum"] += value
            state["count"] += 1
            for index, upper in enumerate(state["buckets"]):
                if value <= upper:
                    state["counts"][index] += 1
                

    def render_prometheus(self) -> str:
        lines: list[str] = []
        with self._lock:
            counters = dict(self._counters)
            histograms = {k: dict(v) for k, v in self._histograms.items()}
        for name in sorted({key[0] for key in counters} | {key[0] for key in histograms}):
            lines.append(f"# HELP {name} {_HELP.get(name, name)}")
            metric_type = "histogram" if any(key[0] == name for key in histograms) else "counter"
            lines.append(f"# TYPE {name} {metric_type}")
            for (metric_name, labels), value in sorted(counters.items()):
                if metric_name != name:
                    continue
                lines.append(f"{name}{self._format_labels(labels)} {_format_value(value)}")
            for (metric_name, labels), state in sorted(histograms.items()):
                if metric_name != name:
                    continue
                for index, upper in enumerate(state["buckets"]):
                    label_text = self._format_labels(labels, {"le": _format_value(upper)})
                    lines.append(f"{name}_bucket{label_text} {state['counts'][index]}")
                label_text = self._format_labels(labels, {"le": "+Inf"})
                lines.append(f"{name}_bucket{label_text} {state['count']}")
                lines.append(f"{name}_sum{self._format_labels(labels)} {_format_value(state['sum'])}")
                lines.append(f"{name}_count{self._format_labels(labels)} {state['count']}")
        return "\n".join(lines) + ("\n" if lines else "")

    @staticmethod
    def _format_labels(
        labels: tuple[tuple[str, str], ...],
        extra: dict[str, str] | None = None,
    ) -> str:
        merged = dict(labels)
        if extra:
            merged.update(extra)
        if not merged:
            return ""
        body = ",".join(
            f'{key}="{_escape_label(value)}"' for key, value in sorted(merged.items())
        )
        return "{" + body + "}"


METRICS = MetricsRegistry()
