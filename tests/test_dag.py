"""Unit tests for VeriFlow DAG Orchestrator."""

import unittest

from veriflow.engine import CycleDetectedError, WorkflowDAG


class TestWorkflowDAG(unittest.TestCase):
    def test_parallel_layers_retries_and_outputs(self) -> None:
        dag = WorkflowDAG()
        attempts = {"flaky": 0}

        dag.add_task("extract_a", lambda _: 10)
        dag.add_task("extract_b", lambda _: 25)

        def flaky(up):
            attempts["flaky"] += 1
            if attempts["flaky"] < 2:
                raise RuntimeError("transient network timeout")
            return up["extract_a"] + up["extract_b"]

        dag.add_task("transform", flaky, deps=("extract_a", "extract_b"), max_retries=2, backoff_sec=0.001)
        dag.add_task("load", lambda up: f"loaded:{up['transform']}", deps=("transform",))

        self.assertEqual(dag.topological_layers(), [["extract_a", "extract_b"], ["transform"], ["load"]])
        res = dag.run()
        self.assertEqual(res["transform"].status, "SUCCEEDED")
        self.assertEqual(res["transform"].attempts, 2)
        self.assertEqual(res["load"].output, "loaded:35")

    def test_cycle_detection_and_failure_skipping(self) -> None:
        cyclic = WorkflowDAG()
        cyclic.add_task("a", lambda _: 1, deps=("b",))
        cyclic.add_task("b", lambda _: 2, deps=("a",))
        with self.assertRaises(CycleDetectedError):
            cyclic.topological_layers()

        dag = WorkflowDAG()
        dag.add_task("fail_step", lambda _: 1 / 0)
        dag.add_task("downstream", lambda _: "never", deps=("fail_step",))
        res = dag.run()
        self.assertEqual(res["fail_step"].status, "FAILED")
        self.assertEqual(res["downstream"].status, "SKIPPED")

    def test_summarize_run(self) -> None:
        dag = WorkflowDAG()
        dag.add_task("ok", lambda _: 42)
        dag.add_task("bad", lambda _: 1 / 0)
        dag.add_task("blocked", lambda _: 0, deps=("bad",))
        summary = WorkflowDAG.summarize(dag.run())
        self.assertEqual(summary["total"], 3)
        self.assertEqual(summary["succeeded"], 1)
        self.assertEqual(summary["failed"], 1)
        self.assertEqual(summary["skipped"], 1)

    def test_to_mermaid_export(self) -> None:
        dag = WorkflowDAG()
        dag.add_task("extract", lambda _: 1)
        dag.add_task("load", lambda _: 2, deps=("extract",))
        diagram = dag.to_mermaid()
        self.assertIn("flowchart TD", diagram)
        self.assertIn("extract --> load", diagram)

    def test_downstream_of_transitive_dependents(self) -> None:
        dag = WorkflowDAG()
        dag.add_task("a", lambda _: 1)
        dag.add_task("b", lambda _: 2, deps=("a",))
        dag.add_task("c", lambda _: 3, deps=("b",))
        self.assertEqual(dag.downstream_of("a"), ["b", "c"])
        self.assertEqual(dag.downstream_of("c"), [])


if __name__ == "__main__":
    unittest.main()
