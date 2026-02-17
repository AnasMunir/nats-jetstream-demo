import { connect } from "@nats-io/transport-node";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { randomUUID } from "crypto";

/**
 * WEBHOOK PRODUCER
 * Simulates RingCentral sending webhook events when calls end
 * Publishes to: "calls.events"
 */

const NATS_URL = process.env.NATS_URL || "localhost:4222";
const STREAM = "CALLS";
const SUBJECT = "calls.events";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const callDurations = [30, 60, 120, 300, 600, 900];
const callers = ["john", "sarah", "mike", "emma", "david", "lisa"];
const randomFrom = <T>(arr: T[]): T =>
  arr[Math.floor(Math.random() * arr.length)]!;

async function main() {
  const nc = await connect({ servers: NATS_URL });
  const jsm = await jetstreamManager(nc);
  const js = jetstream(nc);

  // Create the CALLS stream (idempotent - skip if exists)
  try {
    await jsm.streams.info(STREAM);
    console.log(`Stream "${STREAM}" already exists`);
  } catch {
    await jsm.streams.add({
      name: STREAM,
      subjects: ["calls.>"],
    });
    console.log(`Created stream "${STREAM}" with subjects "calls.>"`);
  }

  console.log("=".repeat(60));
  console.log("RINGCENTRAL WEBHOOK SIMULATOR");
  console.log("=".repeat(60));
  console.log(`Stream: ${STREAM} | Subject: ${SUBJECT}`);
  console.log("Simulating incoming call recording webhooks...\n");

  for (let i = 1; i <= 10; i++) {
    const callId = randomUUID();
    const duration = randomFrom(callDurations);
    const caller = randomFrom(callers);

    const event = {
      callId,
      caller,
      duration,
      audioUrl: `https://media.ringcentral.com/recordings/${callId}.mp3`,
      timestamp: new Date().toISOString(),
      estimatedSizeMB: Math.round(duration / 60),
    };

    // msgID enables built-in deduplication
    const ack = await js.publish(SUBJECT, JSON.stringify(event), {
      msgID: callId,
    });

    console.log(
      `📞 Webhook #${i}: Call from ${caller} (${duration}s, ~${event.estimatedSizeMB}MB) [seq: ${ack.seq}]`
    );

    await sleep(Math.random() * 200 + 100);
  }

  console.log("\nAll webhooks sent to NATS JetStream");
  await nc.drain();
}

main().catch(console.error);
