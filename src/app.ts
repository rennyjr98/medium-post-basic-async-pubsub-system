import { Broker } from "./broker";

const broker = new Broker();

broker.subscribe(
  "helloworld",
  async (msg: any) => {
    console.log("[SUB A] got:", msg.payload, "attempt:", msg.attempt);
  },
  { concurrency: 2, name: "sub-a" }
);

// Forcing failure subscription to show DLQ scenario
let counter = 0;
broker.subscribe(
  "helloworld",
  async (msg: any) => {
    counter++;
    console.log("[SUB B] processing:", msg.payload, "attempt:", msg.attempt);

    if (counter <= 4) {
      throw new Error("Simulated failure");
    }

    console.log("[SUB B] success!");
  },
  {
    concurrency: 1,
    name: "sub-b",
    retry: {
      maxAttempts: 3,
      baseDelayMs: 200,
      strategy: "exponential",
      jitter: true,
      retryOn: (err: unknown) => {
        return err instanceof Error;
      },
    },
    dlqTopic: "helloworld.DLQ",
  }
);

broker.subscribe("helloworld.DLQ", async (msg: any) => {
  console.log("[DLQ] received dead letter:", msg.payload);
});

broker.publish("helloworld", { author: "Rene Rodriguez L" });

setTimeout(() => {
  const dlq = broker.getDLQ("helloworld.DLQ");
  console.log("DLQ entries (in-memory):", dlq.length);
}, 3000);
