# Stages

The [README](../../README.md) pipeline has the stages **read → write → commit**. Each stage admits 1 item at a time, and
items enter it in order. This page adds a **fetch** stage that asks a slow metadata service, and tunes the stages.

## Run several items at once: SetLimit

**fetch** only reads, so several items may run it at once:

```go
c := conveyor.New()
fetch := c.AddStage().SetLimit(3) // 3 items at a time
write := c.AddStage()             // 1 item at a time (default)
commit := c.AddStage()

c.Run(ctx, func(ctx context.Context) error {
    // (1) read a batch: the code before the first MoveTo runs in the implicit "read" stage

    if err := fetch.MoveTo(ctx); err != nil {
        return err
    }
    // (2) fetch metadata: up to 3 items run this code at once

    if err := write.MoveTo(ctx); err != nil {
        return err
    }
    // (3) write to the DB

    if err := commit.MoveTo(ctx); err != nil {
        return err
    }
    // (4) commit offsets / ack messages
    return nil
})
```

### [★ Interactive Demo](https://cardinalby.github.io/go-conveyor/#%7B%22v%22%3A2%2C%22startDelayMs%22%3A1000%2C%22nodes%22%3A%5B%7B%22kind%22%3A%22stage%22%2C%22name%22%3A%22fetch%22%2C%22limit%22%3A3%2C%22queueSize%22%3A0%2C%22delayMs%22%3A2950%7D%2C%7B%22kind%22%3A%22stage%22%2C%22name%22%3A%22write%22%2C%22limit%22%3A1%2C%22queueSize%22%3A0%2C%22delayMs%22%3A1000%7D%2C%7B%22kind%22%3A%22stage%22%2C%22name%22%3A%22commit%22%2C%22limit%22%3A1%2C%22queueSize%22%3A0%2C%22delayMs%22%3A1000%7D%5D%2C%22mode%22%3A%22run%22%2C%22showCode%22%3Afalse%2C%22showLegend%22%3Afalse%7D)
![fetch stage with limit of 3](../res/readme/limit.svg)

Items may finish **fetch** in any order, but they enter **write** in order: if item 4 is done before item 3, it waits
until item 3 enters **write**. Keep limit 1 for stages that must run in order: writes, commits.

## Waiting room: SetQueueSize

An item that can't enter **commit** keeps its **write** slot, so the next item can't start writing. A waiting room
lets the item release **write** while it waits for **commit**:

```go
commit := c.AddStage().SetQueueSize(2) // up to 2 items wait in front of commit
```

### [★ Interactive Demo](https://cardinalby.github.io/go-conveyor/#%7B%22v%22%3A2%2C%22startDelayMs%22%3A1000%2C%22nodes%22%3A%5B%7B%22kind%22%3A%22stage%22%2C%22name%22%3A%22write%22%2C%22limit%22%3A1%2C%22queueSize%22%3A0%2C%22delayMs%22%3A1000%7D%2C%7B%22kind%22%3A%22stage%22%2C%22name%22%3A%22commit%22%2C%22limit%22%3A1%2C%22queueSize%22%3A2%2C%22delayMs%22%3A2150%7D%5D%2C%22mode%22%3A%22run%22%2C%22showCode%22%3Atrue%2C%22showLegend%22%3Afalse%7D)
![waiting room](../res/readme/queue.svg)

- If **commit** has a free slot, the item enters it directly. A waiting room costs nothing while the stage keeps up.
- Items leave the waiting room in order.

## Weights: limit by size, not by count

Batches may have different sizes. To let **fetch** hold up to 300 messages instead of 3 batches, pass the batch size
as the item's weight:

```go
fetch := c.AddStage().SetLimit(300) // up to 300 messages

// in the ItemProcessor:
if err := fetch.MoveTo(ctx, conveyor.WithWeight(len(batch))); err != nil {
    return err
}
```

- An item waits until its weight fits. Items behind it wait too, also if they would fit: entry stays in order.
- An empty stage admits an item heavier than its limit, alone. A batch of 500 messages still gets through.
- The weight applies to this stage only. `write.MoveTo(ctx)` takes 1 slot again.
- A waiting room counts items, not weight.
- `WithWeight` is read at the call. If the batch still grows while the item waits, pass a
  [DynamicWeight](../patterns.md#grow-a-batch-while-the-next-stage-is-full) instead.

## Change limits at runtime

`SetLimit` and `SetQueueSize` are safe to call on a running conveyor, from any goroutine. Lowering a value never
evicts items already inside. [Observability](4_observability.md) shows which node needs more capacity.

---

[⬅ README](../../README.md) | [Fan-out ➡](2_fan-out.md)
