import crypto from "crypto";
import nacl from "tweetnacl";
import naclUtil from "tweetnacl-util";
import { isEncryptedChannel } from "./util";
import type { BatchEvent, PostOptions, ResponseWithIdempotency, TriggerParams } from "./types";
import type Sockudo = require("./sockudo");

function generateUUIDv4(): string {
  const bytes = crypto.randomBytes(16);
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = bytes.toString("hex");
  return [
    hex.slice(0, 8),
    hex.slice(8, 12),
    hex.slice(12, 16),
    hex.slice(16, 20),
    hex.slice(20, 32),
  ].join("-");
}

function ensureJSON(data: unknown): string {
  return typeof data === "string" ? data : JSON.stringify(data);
}

function encrypt(sockudo: Sockudo, channel: string, data: unknown): string {
  if (sockudo.config.encryptionMasterKey === undefined) {
    throw new Error("Set encryptionMasterKey before triggering events on encrypted channels");
  }

  const nonceBytes = nacl.randomBytes(24);
  const ciphertextBytes = nacl.secretbox(
    naclUtil.decodeUTF8(JSON.stringify(data)),
    nonceBytes,
    sockudo.channelSharedSecret(channel),
  );

  return JSON.stringify({
    nonce: naclUtil.encodeBase64(nonceBytes),
    ciphertext: naclUtil.encodeBase64(ciphertextBytes),
  });
}

export interface PreparedTrigger {
  options: PostOptions;
  idempotencyKey?: string;
}

export interface PreparedBatch {
  options: PostOptions;
  idempotencyKeys: string[];
}

export function prepareTrigger(
  sockudo: Sockudo,
  channels: string[],
  eventName: string,
  data: unknown,
  params?: TriggerParams,
): PreparedTrigger {
  const idempotencyKey =
    params?.idempotency_key === true ? generateUUIDv4() : params?.idempotency_key;
  const headers: Record<string, string> = {};

  if (idempotencyKey) {
    headers["X-Idempotency-Key"] = idempotencyKey;
  }

  if (channels.length === 1 && isEncryptedChannel(channels[0])) {
    const channel = channels[0];
    return {
      options: {
        path: "/events",
        body: {
          name: eventName,
          data: encrypt(sockudo, channel, data),
          channels: [channel],
          ...params,
          idempotency_key: idempotencyKey,
        },
        headers,
      },
      idempotencyKey,
    };
  }

  for (const channel of channels) {
    if (isEncryptedChannel(channel)) {
      throw new Error("You cannot trigger to multiple channels when using encrypted channels");
    }
  }

  return {
    options: {
      path: "/events",
      body: {
        name: eventName,
        data: ensureJSON(data),
        channels,
        ...params,
        idempotency_key: idempotencyKey,
      },
      headers,
    },
    idempotencyKey,
  };
}

export function prepareTriggerBatch(sockudo: Sockudo, batch: BatchEvent[]): PreparedBatch {
  const normalizedBatch = batch.map((item) => ({
    ...item,
    data: isEncryptedChannel(item.channel)
      ? encrypt(sockudo, item.channel, item.data)
      : ensureJSON(item.data),
    idempotency_key: item.idempotency_key === true ? generateUUIDv4() : item.idempotency_key,
  }));

  return {
    options: { path: "/batch_events", body: { batch: normalizedBatch } },
    idempotencyKeys: normalizedBatch.flatMap((item) =>
      item.idempotency_key ? [item.idempotency_key] : [],
    ),
  };
}

export function trigger(
  sockudo: Sockudo,
  channels: string[],
  eventName: string,
  data: unknown,
  params?: TriggerParams,
): Promise<ResponseWithIdempotency> {
  const { options } = prepareTrigger(sockudo, channels, eventName, data, params);
  return sockudo.post(options);
}

export function triggerBatch(
  sockudo: Sockudo,
  batch: BatchEvent[],
): Promise<ResponseWithIdempotency> {
  const { options } = prepareTriggerBatch(sockudo, batch);
  return sockudo.post(options);
}
