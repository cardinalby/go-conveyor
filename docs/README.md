# Documentation

- **Guide**: read it in order. It extends the [README](../README.md) pipeline step by step.
- **Patterns**: find the shape for your problem.
- **Reference**: exact rules, for when something surprises you.

## Guide

1. [Stages](guide/1_stages.md): several items at once, waiting rooms, weights
2. [Fan-out](guide/2_fan-out.md): parallel tasks on pools and lanes, task errors
3. [Shutdown](guide/3_shutdown.md): what happens to items in flight, what `Run` returns
4. [Observability](guide/4_observability.md): `Observer` and what to alert on

## Patterns

[Recipes by problem](patterns.md): rounds, follow-ups, a final step after a group of tasks, load then compute,
weighted tasks, `Retain`, `RetainFor`, growing batches, `TryMoveTo`, dead-letter queues, partial batches on shutdown,
`Defer`.

## Reference

- [Ordering](reference/ordering.md): which item or task goes first
- [Backpressure](reference/backpressure.md): when an item releases its previous slot
- [Errors](reference/errors.md): task errors, joins, failures and aborts

## Other

- [Design FAQ](design_faq.md): why the API looks the way it does
- [Benchmarks](benchmarks.md): throughput compared to a channel pipeline

## Glossary

| Term          | Meaning                                                                                   |
|---------------|-------------------------------------------------------------------------------------------|
| item          | one ItemProcessor call: the path of one batch through the nodes                           |
| node          | a stage or a fan-out                                                                      |
| stage         | a node whose code runs in the ItemProcessor (`AddStage`)                                  |
| read stage    | the implicit first stage: the code before the first `MoveTo`, one item at a time          |
| slot          | one unit of a node's limit (`SetLimit`)                                                   |
| waiting room  | a queue in front of a node (`SetQueueSize`)                                               |
| weight        | how many slots an item or task takes (`WithWeight`, `DynamicWeight`), 1 by default        |
| fan-out       | a node whose tasks run in parallel on branches (`AddFanOut`)                              |
| branch        | a pool or a lane of a fan-out                                                             |
| pool          | a branch where a task runs in one step (`AddPool`)                                        |
| lane          | a branch with its own stages; each task travels them as a child item (`AddLane`)          |
| task          | one callback scheduled on a branch (`NewTask`, `NewTasks`)                                |
| body          | all tasks of one item at one fan-out, follow-ups included                                 |
| join          | waiting for a body: the `MoveTo` that leaves the fan-out, `FanOut.Wait`, `TaskGroup.Wait` |
| initial batch | the tasks scheduled before entering a fan-out, or the first `Schedule` after entering     |
| abort         | an item stopped by shutdown; not reported as a failure                                    |
