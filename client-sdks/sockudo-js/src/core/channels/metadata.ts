import type { MessageExtras, SockudoEvent, WireSerial } from "../connection/protocol/message-types";

/**
 * Per-event metadata passed as the second argument to channel listeners.
 *
 * Protocol V1 deliveries only carry `user_id` (client events on presence
 * channels). Protocol V2 deliveries also carry the envelope fields Sockudo
 * adds for continuity, deduplication, filtering, and versioned messages.
 */
interface Metadata {
  user_id?: string;
  message_id?: string;
  stream_id?: string;
  serial?: WireSerial;
  extras?: MessageExtras;
  tags?: Record<string, string>;
}

/** Copy the V2 envelope fields of a delivery into listener metadata. */
export function envelopeMetadata(event: SockudoEvent): Metadata {
  const metadata: Metadata = {};
  if (event.user_id) metadata.user_id = event.user_id;
  if (event.message_id !== undefined) metadata.message_id = event.message_id;
  if (event.stream_id !== undefined) metadata.stream_id = event.stream_id;
  if (event.serial !== undefined) metadata.serial = event.serial;
  if (event.extras !== undefined) metadata.extras = event.extras;
  const tags = (event as { tags?: unknown }).tags;
  if (tags && typeof tags === "object") metadata.tags = tags as Record<string, string>;
  return metadata;
}

export default Metadata;
