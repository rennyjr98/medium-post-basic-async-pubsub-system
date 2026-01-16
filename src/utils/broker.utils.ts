export type JSONValue =
  | string
  | number
  | boolean
  | null
  | { [k: string]: JSONValue }
  | JSONValue[];

export type Handler<TPayload = any> = (
  msg: BrokerMessage<TPayload>
) => Promise<void> | void;

export type RetryPolicy = {
  maxAttempts: number;
  baseDelayMs: number;
  maxDelayMs?: number;
  strategy?: "exponential" | "linear";
  jitter?: boolean;
  retryOn?: (err: unknown) => boolean;
};

export type SubscribeOptions = {
  concurrency?: number;
  retry?: Partial<RetryPolicy>;
  dlqTopic?: string; // where to send dead letters (defaults to `${topic}.DLQ`)
  name?: string;
};

export type PublishOptions = {
  key?: string;
  headers?: Record<string, string>;
};

export type BrokerMessage<TPayload = any> = {
  id: string;
  topic: string;
  payload: TPayload;
  headers: Record<string, string>;
  key?: string;

  attempt: number;
  createdAt: number;
};

export type Envelope<TPayload = any> = {
  msg: BrokerMessage<TPayload>;
  nextRunAt: number;
  lastError?: unknown;
};

export type DeadLetter<TPayload = any> = {
  original: BrokerMessage<TPayload>;
  failedAt: number;
  attempts: number;
  error: unknown;
  subscriberName?: string;
};

export type Subscription = {
  topic: string;
  name?: string;
  handler: Handler;
  concurrency: number;
  retry: RetryPolicy;
  dlqTopic: string;

  inFlight: number;
};

export type TopicState = {
  queue: Envelope[];
  subscriptions: Subscription[];
};

export const DEFAULT_RETRY: RetryPolicy = {
  maxAttempts: 5,
  baseDelayMs: 250,
  maxDelayMs: 10_000,
  strategy: "exponential",
  jitter: true,
  retryOn: () => true,
};

export function computeDelayMs(policy: RetryPolicy, attempt: number): number {
  const n = Math.max(1, attempt - 1);

  let delay =
    policy.strategy === "linear"
      ? policy.baseDelayMs * n
      : policy.baseDelayMs * Math.pow(2, n - 1);

  if (policy.maxDelayMs != null) delay = Math.min(delay, policy.maxDelayMs);

  if (policy.jitter) {
    delay = Math.floor(Math.random() * delay);
  }

  return Math.max(0, delay);
}
