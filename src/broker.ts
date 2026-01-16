import { randomUUID } from "node:crypto";
import {
  BrokerMessage,
  computeDelayMs,
  DeadLetter,
  DEFAULT_RETRY,
  Envelope,
  Handler,
  PublishOptions,
  SubscribeOptions,
  Subscription,
  TopicState,
} from "./utils/broker.utils";

export class Broker {
  private topics = new Map<string, TopicState>();
  private dlq = new Map<string, DeadLetter[]>();

  private isRunning = false;
  private tickTimer: NodeJS.Timeout | null = null;

  constructor(private tickIntervalMs: number = 20) {}

  start() {
    if (this.isRunning) return;
    this.isRunning = true;
    this.scheduleTick(0);
  }

  stop() {
    this.isRunning = false;
    if (this.tickTimer) clearTimeout(this.tickTimer);
    this.tickTimer = null;
  }

  subscribe(topic: string, handler: Handler, opts: SubscribeOptions = {}) {
    const state = this.getOrCreateTopic(topic);

    const subscription: Subscription = {
      topic,
      name: opts.name,
      handler,
      concurrency: Math.max(1, opts.concurrency ?? 1),
      retry: { ...DEFAULT_RETRY, ...(opts.retry ?? {}) },
      dlqTopic: opts.dlqTopic ?? `${topic}.DLQ`,
      inFlight: 0,
    };

    state.subscriptions.push(subscription);

    this.start();

    return () => {
      const s = this.topics.get(topic);
      if (!s) return;
      s.subscriptions = s.subscriptions.filter((sub) => sub !== subscription);
    };
  }

  publish<TPayload = any>(
    topic: string,
    payload: TPayload,
    opts: PublishOptions = {}
  ) {
    const state = this.getOrCreateTopic(topic);

    const env: Envelope<TPayload> = {
      msg: {
        id: randomUUID(),
        topic,
        payload,
        headers: opts.headers ?? {},
        key: opts.key,
        attempt: 1,
        createdAt: Date.now(),
      },
      nextRunAt: Date.now(),
    };

    state.queue.push(env);
  }

  getDLQ(topic: string): DeadLetter[] {
    return this.dlq.get(topic) ?? [];
  }

  getQueueSize(topic: string): number {
    return this.topics.get(topic)?.queue.length ?? 0;
  }

  private getOrCreateTopic(topic: string): TopicState {
    const existing = this.topics.get(topic);
    if (existing) return existing;
    const created: TopicState = { queue: [], subscriptions: [] };
    this.topics.set(topic, created);
    return created;
  }

  private scheduleTick(delayMs: number) {
    if (!this.isRunning) return;
    if (this.tickTimer) clearTimeout(this.tickTimer);
    this.tickTimer = setTimeout(() => this.tick(), delayMs);
  }

  private tick() {
    if (!this.isRunning) return;

    const now = Date.now();
    let earliestNextRun: number | null = null;

    for (const [topic, state] of this.topics.entries()) {
      if (state.subscriptions.length === 0) continue;
      if (state.queue.length === 0) continue;

      // We do a simple scan of the queue and dispatch eligible messages.
      // For a bigger system, you’d use a priority queue by nextRunAt.
      const remaining: Envelope[] = [];
      for (const env of state.queue) {
        if (env.nextRunAt > now) {
          remaining.push(env);
          earliestNextRun =
            earliestNextRun == null
              ? env.nextRunAt
              : Math.min(earliestNextRun, env.nextRunAt);
          continue;
        }

        const dispatched = this.dispatchToSubscriptions(state, env);
        if (!dispatched) {
          // No capacity right now — keep it in the queue for next tick
          remaining.push(env);
          earliestNextRun =
            earliestNextRun == null ? now : Math.min(earliestNextRun, now);
        }
      }

      state.queue = remaining;
    }

    // Schedule next tick
    if (earliestNextRun == null) {
      // nothing pending; poll lightly
      this.scheduleTick(this.tickIntervalMs);
    } else {
      const delay = Math.max(0, earliestNextRun - Date.now());
      this.scheduleTick(Math.min(this.tickIntervalMs, delay));
    }
  }

  private dispatchToSubscriptions(state: TopicState, env: Envelope): boolean {
    // Fan-out to all subscribers of this topic.
    // Each subscriber has its own concurrency limit (workers).
    let anyDispatched = false;

    for (const sub of state.subscriptions) {
      if (sub.inFlight >= sub.concurrency) continue;

      anyDispatched = true;
      sub.inFlight++;

      // Run handler asynchronously (worker)
      Promise.resolve()
        .then(() => sub.handler(env.msg))
        .then(() => {
          // ACK: success, nothing else to do
        })
        .catch((err) => {
          // NACK: handle retry / DLQ
          const shouldRetry = sub.retry.retryOn ? sub.retry.retryOn(err) : true;

          if (!shouldRetry) {
            this.sendToDLQ(sub, env.msg, err);
            return;
          }

          const nextAttempt = env.msg.attempt + 1;

          if (nextAttempt > sub.retry.maxAttempts) {
            this.sendToDLQ(sub, env.msg, err);
            return;
          }

          const delayMs = computeDelayMs(sub.retry, nextAttempt);

          // Re-enqueue with incremented attempt and scheduled time
          const retryEnv: Envelope = {
            msg: {
              ...env.msg,
              attempt: nextAttempt,
            },
            nextRunAt: Date.now() + delayMs,
            lastError: err,
          };

          // Important: put it back into the topic queue
          const topicState = this.topics.get(sub.topic);
          topicState?.queue.push(retryEnv);
        })
        .finally(() => {
          sub.inFlight--;
        });
    }

    return anyDispatched;
  }

  private sendToDLQ(sub: Subscription, msg: BrokerMessage, err: unknown) {
    const dlqTopic = sub.dlqTopic;

    const entry: DeadLetter = {
      original: msg,
      failedAt: Date.now(),
      attempts: msg.attempt,
      error: err,
      subscriberName: sub.name,
    };

    if (!this.dlq.has(dlqTopic)) this.dlq.set(dlqTopic, []);
    this.dlq.get(dlqTopic)!.push(entry);

    this.publish(dlqTopic, entry);
  }
}
