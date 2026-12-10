# VeriFlow DAG Orchestrator

<p align="left">
  <img src="https://img.shields.io/badge/Domain-Workflow_Engine-8B5CF6?style=flat-square" alt="Workflow Engine"/>
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square" alt="Python"/>
  <img src="https://img.shields.io/badge/License-MIT-0EA5E9?style=flat-square" alt="MIT"/>
</p>

**VeriFlow DAG Orchestrator** executes typed directed acyclic workflows with **Kahn's topological layer scheduling**, concurrent layer execution, exponential-backoff retries, cycle detection, and automatic downstream skip propagation.

```mermaid
flowchart TD
  A["extract_a"] --> C["transform (retries=2)"]
  B["extract_b"] --> C
  C --> D["load"]
```

## Quickstart

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
```
