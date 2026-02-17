import { connect } from "@nats-io/transport-node";
import { jetstream, jetstreamManager, AckPolicy } from "@nats-io/jetstream";

/**
 * CHECKER SERVICE
 * Consumes: "calls.events"
 * Produces: "calls.ready" (if recording is available)
 *
 * Retries are handled by NATS JetStream natively:
 * - msg.nak(delayMs) → NATS redelivers after delay
 * - MaxDeliver: 5 → after 5 attempts, message is terminated (DLQ advisory)
 * - No manual retry topics or DLQ topics needed!
 */

const NATS_URL = process.env.NATS_URL || "localhost:4222";
const STREAM = "CALLS";
const SUBJECT_IN = "calls.events";
const SUBJECT_OUT = "calls.ready";
const CONSUMER_NAME = "checker";

const MAX_RETRIES = 5;
const RETRY_DELAY_MS = 3_000; // 3s for demo (2 min in production)

let metrics = { processed: 0, ready: 0, retried: 0, failed: 0 };

// Track which calls are "ready" (simulated)
const readyAfterRetry: Record<string, number> = {};

async function checkRecordingStatus(callId: string, retryCount: number): Promise<boolean> {
  if (!readyAfterRetry[callId]) {
    readyAfterRetry[callId] = Math.floor(Math.random() * 3) + 2; // Ready after 2-4 retries
  }
  return retryCount >= readyAfterRetry[callId];
}

async function main() {
  const nc = await connect({ servers: NATS_URL });
  const jsm = await jetstreamManager(nc);
  const js = jetstream(nc);

  // Create durable consumer with retry config
  try {
    await jsm.consumers.info(STREAM, CONSUMER_NAME);
  } catch {
    await jsm.consumers.add(STREAM, {
      durable_name: CONSUMER_NAME,
      filter_subject: SUBJECT_IN,
      ack_policy: AckPolicy.Explicit,
      max_deliver: MAX_RETRIES,
      // Backoff schedule: 3s between each retry (in nanoseconds)
      backoff: Array(MAX_RETRIES - 1).fill(RETRY_DELAY_MS * 1_000_000),
    });
  }

  const consumer = await js.consumers.get(STREAM, CONSUMER_NAME);

  console.log("=".repeat(60));
  console.log("CHECKER SERVICE");
  console.log("=".repeat(60));
  console.log(`Listening: ${SUBJECT_IN}`);
  console.log(`Producing: ${SUBJECT_OUT}`);
  console.log(`Max retries: ${MAX_RETRIES}, Delay: ${RETRY_DELAY_MS}ms`);
  console.log(`Retries: Built-in NATS NAK + backoff (no retry topic needed!)\n`);

  setInterval(() => {
    console.log(`📊 Metrics: ${JSON.stringify(metrics)}`);
  }, 5000);

  const messages = await consumer.consume();

  for await (const msg of messages) {
    const event = JSON.parse(msg.string());
    const deliveryCount = msg.info.deliveryCount; // 1-based: first delivery = 1
    const retryCount = deliveryCount - 1; // 0-based for our logic

    console.log(`\n📥 [${SUBJECT_IN}] Call ${event.callId.slice(0, 8)}... (delivery: ${deliveryCount}/${MAX_RETRIES})`);
    metrics.processed++;

    const isReady = await checkRecordingStatus(event.callId, retryCount);

    if (isReady) {
      // Recording is ready - publish to calls.ready and ack
      await js.publish(SUBJECT_OUT, JSON.stringify({
        ...event,
        readyAt: new Date().toISOString(),
      }), { msgID: `ready-${event.callId}` });

      msg.ack();
      metrics.ready++;
      console.log(`   ✅ READY after ${retryCount} retries → ${SUBJECT_OUT}`);
    } else if (retryCount + 1 >= MAX_RETRIES) {
      // Max deliveries reached - ack to remove (NATS advisory logs this)
      msg.term();
      metrics.failed++;
      console.log(`   ❌ FAILED (max retries exceeded) → terminated`);
    } else {
      // Not ready - NAK with delay, NATS will redeliver automatically
      msg.nak(RETRY_DELAY_MS);
      metrics.retried++;
      console.log(`   ⏳ NOT READY → NAK (NATS will redeliver in ${RETRY_DELAY_MS}ms)`);
    }
  }
}

main().catch(console.error);

process.on("SIGINT", () => process.exit(0));
