import { connect } from "@nats-io/transport-node";
import { jetstream, jetstreamManager, AckPolicy } from "@nats-io/jetstream";

/**
 * FIREFLIES PROCESSOR
 * Consumes: "calls.uploaded" (after S3 upload completes)
 * Uses S3 URL to send to Fireflies API
 * SLOW: 5-10 seconds per file (simulating 30-60 min in real life)
 *
 * TWO LAYERS OF RATE LIMITING (both handled by NATS natively):
 *
 * 1. CONCURRENCY LIMIT (MaxAckPending=3):
 *    NATS only delivers 3 unacked messages at a time — built-in backpressure.
 *
 * 2. API COOLOFF (msg.nak with delay):
 *    When Fireflies returns 429 + retryAfter, we call msg.nak(cooloffMs).
 *    NATS reschedules the message for redelivery after the cooloff period.
 *    No manual retry loops, no setTimeout queues — NATS handles it all.
 */

const NATS_URL = process.env.NATS_URL || "localhost:4222";
const STREAM = "CALLS";
const SUBJECT_IN = "calls.uploaded";
const CONSUMER_NAME = "fireflies";

const CONSUMER_ID = process.env.CONSUMER_ID || "1";
const MAX_CONCURRENT = 3;

const RATE_LIMIT_CHANCE = 0.35; // 35% of requests get rate-limited
const COOLOFF_MIN_MS = 4000; // Cooloff between 4-8 seconds
const COOLOFF_MAX_MS = 8000;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

class RateLimitError extends Error {
  retryAfterMs: number;
  retryAt: Date;

  constructor(retryAfterMs: number) {
    const retryAt = new Date(Date.now() + retryAfterMs);
    super(`429 Too Many Requests — retry after ${retryAt.toISOString()}`);
    this.retryAfterMs = retryAfterMs;
    this.retryAt = retryAt;
  }
}

let metrics = { processed: 0, rateLimited: 0, retries: 0 };

async function simulateFireflies(event: any, attempt: number) {
  console.log(`   S3 URL: ${event.s3Url}`);
  console.log(`   Attempt: #${attempt}`);

  // Simulate Fireflies API responding with 429 + retryAfter cooloff
  if (Math.random() < RATE_LIMIT_CHANCE) {
    const cooloffMs =
      Math.random() * (COOLOFF_MAX_MS - COOLOFF_MIN_MS) + COOLOFF_MIN_MS;
    throw new RateLimitError(cooloffMs);
  }

  const processingTime = Math.random() * 5000 + 5000;
  console.log(`   Processing (${(processingTime / 1000).toFixed(1)}s)...`);
  await sleep(processingTime);
  return { transcript: "...", summary: "..." };
}

async function main() {
  const nc = await connect({ servers: NATS_URL });
  const jsm = await jetstreamManager(nc);
  const js = jetstream(nc);

  // Create durable consumer with MaxAckPending for rate limiting
  try {
    await jsm.consumers.info(STREAM, CONSUMER_NAME);
  } catch {
    await jsm.consumers.add(STREAM, {
      durable_name: CONSUMER_NAME,
      filter_subject: SUBJECT_IN,
      ack_policy: AckPolicy.Explicit,
      // NATS only delivers 3 unacked messages at a time - built-in rate limiting!
      max_ack_pending: MAX_CONCURRENT,
    });
  }

  const consumer = await js.consumers.get(STREAM, CONSUMER_NAME);

  console.log("=".repeat(60));
  console.log(`FIREFLIES PROCESSOR #${CONSUMER_ID}`);
  console.log("=".repeat(60));
  console.log(`Consumer: ${CONSUMER_NAME} (durable)`);
  console.log(`Max Concurrent: ${MAX_CONCURRENT} (via NATS MaxAckPending)`);
  console.log(`Rate Limit Chance: ${RATE_LIMIT_CHANCE * 100}% (simulated 429s)`);
  console.log(`Cooloff Range: ${COOLOFF_MIN_MS / 1000}-${COOLOFF_MAX_MS / 1000}s (via msg.nak delay)`);
  console.log(`Listening: ${SUBJECT_IN}\n`);

  setInterval(() => {
    console.log(`📊 [C${CONSUMER_ID}] ${JSON.stringify(metrics)}`);
  }, 3000);

  const messages = await consumer.consume();

  for await (const msg of messages) {
    const event = JSON.parse(msg.string());
    const attempt = msg.info.deliveryCount;

    if (attempt > 1) metrics.retries++;

    console.log(`\n🔥 [C${CONSUMER_ID}] Fireflies: ${event.caller}'s call`);

    try {
      await simulateFireflies(event, attempt);
      msg.ack();
      metrics.processed++;
      console.log(`   ✅ Done | Total: ${metrics.processed}`);
    } catch (err) {
      if (err instanceof RateLimitError) {
        metrics.rateLimited++;
        const delaySec = (err.retryAfterMs / 1000).toFixed(1);
        console.log(`   ⏳ 429 Rate Limited! Cooloff: ${delaySec}s (retry at ${err.retryAt.toLocaleTimeString()})`);
        console.log(`   → msg.nak(${delaySec}s) — NATS will redeliver after cooloff`);
        // NATS handles the retry scheduling — message goes back to pending
        // and gets redelivered after the cooloff period expires
        msg.nak(err.retryAfterMs);
      } else {
        console.error(`   ❌ Unexpected error:`, err);
        msg.nak(5000);
      }
    }
  }
}

main().catch(console.error);

process.on("SIGINT", () => process.exit(0));
