# Guide

Read in order. Each page extends the [README](../../README.md) pipeline: read → fetch → dbsWrite → commit.

1. [Stages](1_stages.md): several items at once, waiting rooms, weights
2. [Fan-out](2_fan-out.md): parallel tasks on pools and lanes, task errors
3. [Shutdown](3_shutdown.md): what happens to items in flight, what `Run` returns
4. [Observability](4_observability.md): `Observer` and what to alert on

Then: [Patterns](../patterns.md) for recipes by problem, [Reference](../reference) for exact rules.

---

[⬅ Documentation](../README.md)
