import { connect } from "@nats-io/transport-node";
import { jetstream, jetstreamManager, AckPolicy } from "@nats-io/jetstream";

/**
 * DOWNLOADER SERVICE
 * Consumes: "calls.ready"
 * Produces: "calls.downloaded"
 * Simulates downloading audio files (1-5 seconds)
 *
 * Idempotency: Handled by NATS JetStream msgID deduplication
 */

const NATS_URL = process.env.NATS_URL || "localhost:4222";
const STREAM = "CALLS";
const SUBJECT_IN = "calls.ready";
const SUBJECT_OUT = "calls.downloaded";
const CONSUMER_NAME = "downloader";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let metrics = { processed: 0 };

async function simulateDownload(event: any): Promise<string> {
  const downloadTime = (event.estimatedSizeMB || 1) * 1000;
  console.log(`   Downloading ${event.estimatedSizeMB}MB...`);
  await sleep(downloadTime);
  return `/tmp/recordings/${event.callId}.mp3`;
}

async function main() {
  const nc = await connect({ servers: NATS_URL });
  const jsm = await jetstreamManager(nc);
  const js = jetstream(nc);

  // Create durable consumer
  try {
    await jsm.consumers.info(STREAM, CONSUMER_NAME);
  } catch {
    await jsm.consumers.add(STREAM, {
      durable_name: CONSUMER_NAME,
      filter_subject: SUBJECT_IN,
      ack_policy: AckPolicy.Explicit,
    });
  }

  const consumer = await js.consumers.get(STREAM, CONSUMER_NAME);

  console.log("=".repeat(60));
  console.log("DOWNLOADER SERVICE");
  console.log("=".repeat(60));
  console.log(`Listening: ${SUBJECT_IN} -> Producing: ${SUBJECT_OUT}`);
  console.log(`Idempotency: NATS JetStream msgID dedup\n`);

  setInterval(() => {
    console.log(`📊 Metrics: ${JSON.stringify(metrics)}`);
  }, 5000);

  const messages = await consumer.consume();

  for await (const msg of messages) {
    const event = JSON.parse(msg.string());

    console.log(`\n⬇️  Downloading: ${event.callId.slice(0, 8)}... (${event.estimatedSizeMB}MB)`);

    const localPath = await simulateDownload(event);

    // msgID dedup prevents duplicate downstream messages
    await js.publish(SUBJECT_OUT, JSON.stringify({
      ...event,
      localPath,
      downloadedAt: new Date().toISOString(),
    }), { msgID: `downloaded-${event.callId}` });

    msg.ack();
    metrics.processed++;
    console.log(`   ✅ Done: ${event.callId.slice(0, 8)}... | Total: ${metrics.processed}`);
  }
}

main().catch(console.error);

process.on("SIGINT", () => process.exit(0));
