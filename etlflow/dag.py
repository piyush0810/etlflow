"""A minimal DAG execution engine.

Nodes declare dependencies; the engine resolves topological order, passes
upstream results downstream, retries transient failures, and skips
descendants of a failed node instead of crashing the whole run.
"""
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable


class NodeStatus(str, Enum):
    PENDING = "pending"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"     # an upstream dependency failed


@dataclass
class Node:
    name: str
    fn: Callable[..., Any]           # receives upstream results as kwargs
    depends_on: list[str] = field(default_factory=list)
    retries: int = 0
    retry_delay_s: float = 0.5


@dataclass
class NodeRun:
    status: NodeStatus = NodeStatus.PENDING
    result: Any = None
    error: str | None = None
    attempts: int = 0
    duration_s: float = 0.0


class DAG:
    def __init__(self, name: str):
        self.name = name
        self.nodes: dict[str, Node] = {}

    def add(self, name: str, fn: Callable, depends_on: list[str] | None = None,
            retries: int = 0) -> "DAG":
        if name in self.nodes:
            raise ValueError(f"duplicate node: {name}")
        self.nodes[name] = Node(name, fn, depends_on or [], retries)
        return self

    # -- validation ---------------------------------------------------------

    def topological_order(self) -> list[str]:
        for node in self.nodes.values():
            for dep in node.depends_on:
                if dep not in self.nodes:
                    raise ValueError(f"node '{node.name}' depends on unknown '{dep}'")

        order: list[str] = []
        state: dict[str, int] = {}   # 0=unvisited 1=visiting 2=done

        def visit(name: str):
            if state.get(name) == 1:
                raise ValueError(f"cycle detected involving '{name}'")
            if state.get(name) == 2:
                return
            state[name] = 1
            for dep in self.nodes[name].depends_on:
                visit(dep)
            state[name] = 2
            order.append(name)

        for name in self.nodes:
            visit(name)
        return order

    # -- execution ----------------------------------------------------------

    def run(self) -> dict[str, NodeRun]:
        runs = {name: NodeRun() for name in self.nodes}

        for name in self.topological_order():
            node, run = self.nodes[name], runs[name]

            failed_deps = [d for d in node.depends_on
                           if runs[d].status != NodeStatus.SUCCESS]
            if failed_deps:
                run.status = NodeStatus.SKIPPED
                run.error = f"upstream not successful: {failed_deps}"
                continue

            upstream = {d: runs[d].result for d in node.depends_on}
            start = time.monotonic()
            for attempt in range(node.retries + 1):
                run.attempts = attempt + 1
                try:
                    run.result = node.fn(**upstream)
                    run.status = NodeStatus.SUCCESS
                    break
                except Exception as e:  # noqa: BLE001 - engine must contain any node error
                    run.error = f"{type(e).__name__}: {e}"
                    if attempt < node.retries:
                        time.sleep(node.retry_delay_s)
            else:
                run.status = NodeStatus.FAILED
            run.duration_s = round(time.monotonic() - start, 4)

        return runs
