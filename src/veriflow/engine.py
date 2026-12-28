"""Deterministic DAG workflow execution engine."""

from __future__ import annotations

from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import time
from typing import Any, Callable


class CycleDetectedError(ValueError):
    """Raised when workflow dependencies form a cycle."""


@dataclass
class TaskNode:
    name: str
    fn: Callable[[dict[str, Any]], Any]
    deps: tuple[str, ...] = ()
    max_retries: int = 0
    backoff_sec: float = 0.01


@dataclass
class NodeResult:
    name: str
    status: str  # SUCCEEDED | FAILED | SKIPPED
    attempts: int
    output: Any = None
    error: str | None = None
    duration_ms: float = 0.0


@dataclass
class WorkflowDAG:
    nodes: dict[str, TaskNode] = field(default_factory=dict)

    def add_task(
        self,
        name: str,
        fn: Callable[[dict[str, Any]], Any],
        *,
        deps: tuple[str, ...] = (),
        max_retries: int = 0,
        backoff_sec: float = 0.01,
    ) -> None:
        if name in self.nodes:
            raise ValueError(f"Duplicate task '{name}'")
        self.nodes[name] = TaskNode(
            name=name, fn=fn, deps=tuple(deps), max_retries=max_retries, backoff_sec=backoff_sec
        )

    def topological_layers(self) -> list[list[str]]:
        """Computes parallel execution layers via Kahn's algorithm."""
        for node in self.nodes.values():
            for dep in node.deps:
                if dep not in self.nodes:
                    raise KeyError(f"Task '{node.name}' depends on unknown task '{dep}'")

        in_degree = {name: len(node.deps) for name, node in self.nodes.items()}
        dependents: dict[str, list[str]] = defaultdict(list)
        for name, node in self.nodes.items():
            for dep in node.deps:
                dependents[dep].append(name)

        queue = deque(sorted(name for name, deg in in_degree.items() if deg == 0))
        layers: list[list[str]] = []
        visited = 0

        while queue:
            layer = list(queue)
            queue.clear()
            layers.append(layer)
            visited += len(layer)
            next_ready = []
            for current in layer:
                for child in dependents[current]:
                    in_degree[child] -= 1
                    if in_degree[child] == 0:
                        next_ready.append(child)
            queue.extend(sorted(next_ready))

        if visited != len(self.nodes):
            raise CycleDetectedError("Workflow graph contains at least one cycle")
        return layers

    def downstream_of(self, task_name: str) -> list[str]:
        """Returns sorted transitive dependent task names for a given task."""
        if task_name not in self.nodes:
            raise KeyError(f"Unknown task '{task_name}'")
        dependents: dict[str, list[str]] = defaultdict(list)
        for name, node in self.nodes.items():
            for dep in node.deps:
                dependents[dep].append(name)
        seen: set[str] = set()
        queue = deque(dependents[task_name])
        while queue:
            curr = queue.popleft()
            if curr not in seen:
                seen.add(curr)
                queue.extend(dependents[curr])
        return sorted(seen)

    def to_mermaid(self) -> str:
        """Exports the workflow graph as a Mermaid flowchart."""
        lines = ["flowchart TD"]
        for name in sorted(self.nodes):
            node = self.nodes[name]
            if not node.deps:
                lines.append(f"  {name}")
            for dep in node.deps:
                lines.append(f"  {dep} --> {name}")
        return "\n".join(lines)

    def run(self, *, max_workers: int = 4) -> dict[str, NodeResult]:
        layers = self.topological_layers()
        results: dict[str, NodeResult] = {}

        for layer in layers:
            with ThreadPoolExecutor(max_workers=min(max_workers, max(1, len(layer)))) as pool:
                futures = {}
                for task_name in layer:
                    node = self.nodes[task_name]
                    if any(results[d].status != "SUCCEEDED" for d in node.deps):
                        results[task_name] = NodeResult(
                            name=task_name,
                            status="SKIPPED",
                            attempts=0,
                            error="Upstream dependency failed or skipped",
                        )
                    else:
                        upstream_outputs = {d: results[d].output for d in node.deps}
                        futures[task_name] = pool.submit(self._execute_node, node, upstream_outputs)

                for task_name, future in futures.items():
                    results[task_name] = future.result()

        return results

    @staticmethod
    def summarize(results: dict[str, NodeResult]) -> dict[str, Any]:
        """Returns aggregate execution counts and total task duration in ms."""
        counts = {"SUCCEEDED": 0, "FAILED": 0, "SKIPPED": 0}
        total_ms = 0.0
        for res in results.values():
            counts[res.status] = counts.get(res.status, 0) + 1
            total_ms += res.duration_ms
        return {
            "total": len(results),
            "succeeded": counts["SUCCEEDED"],
            "failed": counts["FAILED"],
            "skipped": counts["SKIPPED"],
            "total_duration_ms": round(total_ms, 3),
        }

    @staticmethod
    def _execute_node(node: TaskNode, upstream: dict[str, Any]) -> NodeResult:
        started = time.perf_counter()
        last_error: str | None = None
        for attempt in range(1, node.max_retries + 2):
            try:
                out = node.fn(upstream)
                elapsed = (time.perf_counter() - started) * 1000.0
                return NodeResult(
                    name=node.name,
                    status="SUCCEEDED",
                    attempts=attempt,
                    output=out,
                    duration_ms=round(elapsed, 3),
                )
            except Exception as exc:  # noqa: BLE001
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt <= node.max_retries:
                    time.sleep(node.backoff_sec * (2 ** (attempt - 1)))

        elapsed = (time.perf_counter() - started) * 1000.0
        return NodeResult(
            name=node.name,
            status="FAILED",
            attempts=node.max_retries + 1,
            error=last_error,
            duration_ms=round(elapsed, 3),
        )
