# Async Pub/Sub System (from scratch)

This project is a **from-scratch, in-memory Publish/Subscribe (Pub/Sub) system** written in TypeScript.

It is intentionally **not** built on top of Kafka, RabbitMQ, Redis, SNS, SQS, or any other broker.  
The goal is to explain and demonstrate **how a Pub/Sub system actually works internally**:

- async message delivery
- queues
- workers / concurrency
- retries with backoff
- Dead Letter Queue (DLQ)

This repository is a companion example for a technical blog post.

---

## Why this project exists

Many developers know **how to use** a pub/sub system.

Very few understand:

- where messages are queued
- how retries are scheduled
- how workers are coordinated
- when a message is considered “dead”
- why failures don’t block the system

This project focuses on **the mechanics**, not production-grade durability.

You can find the explanation in detailed in my blog post:
[How to Build a Pub/Sub System from Scratch (and Understand How It Really Works)](https://medium.com/@_RR/d6d05c81de8d)

---

## Features

- ✅ Topic-based publish / subscribe
- ✅ In-memory queues per topic
- ✅ Async delivery (non-blocking handlers)
- ✅ Per-subscriber concurrency (workers)
- ✅ Retry policy with backoff
- ✅ Dead Letter Queue (DLQ)
- ✅ DLQ can also be consumed as a topic
- ❌ No persistence (by design)
- ❌ No ordering guarantees
- ❌ No consumer groups (fan-out model)

---

## Mental model (important)

This broker works with **three core concepts**:

### 1. Topics

A topic owns:

- a **queue of pending messages**
- a list of **subscriptions**

### 2. Queue

The queue contains messages that:

- are ready to be delivered, or
- are waiting for a retry (`nextRunAt`)

Messages are **not executed immediately** when published.

### 3. Broker loop (`start → tick`)

The broker runs an internal loop (`tick`) that:

1. Scans topic queues
2. Finds messages eligible for execution
3. Dispatches them to available workers
4. Schedules retries or DLQ if needed

Think of it as a **mini event loop inside the broker**.

---

## Core concepts in the code

### `publish(topic, payload)`

- Creates a message envelope
- Pushes it into the topic queue
- Does **not** execute the message immediately

```ts
broker.publish("helloworld", { author: "Rene Rodriguez L" });
```

- subscribe(topic, handler, options)
- Registers a handler for a topic
- Defines concurrency (workers)
- Defines retry policy and DLQ topic
- Automatically starts the broker loop

```
broker.subscribe(
  "helloworld",
  async (msg) => {
    console.log(msg.payload);
  },
  { concurrency: 2 }
);
```

## Broker loop (start + tick)

- The broker starts automatically on first subscription
- A timer-driven loop (tick) processes queues
- Messages are dispatched only when:
  - nextRunAt <= now
  - the subscriber has available worker capacity

This is where async delivery actually happens.

## Async workers & concurrency

Each subscription has:

- concurrency: max parallel executions
- inFlight: current running handlers

If all workers are busy, messages stay in the queue until a worker frees up.

## Retries

If a handler throws:

- the broker decides if the error is retryable
- attempt count is incremented
- a delay is calculated (exponential or linear backoff)
- the message is re-queued with a future nextRunAt

```
retry: {
  maxAttempts: 3,
  baseDelayMs: 200,
  strategy: "exponential",
  jitter: true
}
```

## Dead Letter Queue (DLQ)

When:

- retries are exhausted, or
- the error is non-retryable

The message is:

- Stored in an in-memory DLQ store
- Published to a DLQ topic (e.g. helloworld.DLQ)

This allows:

- inspection
- alerting
- reprocessing
- debugging

## Example output explained

```
[SUB A] got: ... attempt: 1
[SUB B] processing: ... attempt: 1
[SUB A] got: ... attempt: 2
[SUB B] processing: ... attempt: 2
[SUB A] got: ... attempt: 3
[SUB B] processing: ... attempt: 3
[DLQ] received dead letter: ...
```

What this means:

- The message is broadcast to all subscribers (fan-out)
- One subscriber fails repeatedly
- The broker retries with backoff
- After max attempts, the message is sent to DLQ

## Install & Run

```
npm install
npm start
```

Under the hood:

```
tsx src/app.ts
```

## Limitations (by design)

This broker is educational, not production-ready. Missing features on purpose:

- persistence / disk storage
- ordering guarantees
- consumer groups
- exactly-once delivery
- backpressure policies
- partitioning

Each of those adds significant complexity and is best understood after mastering this model.
