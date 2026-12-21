import type Client = require("./sockudo");
import crypto from "crypto";
import type Sockudo = require("../index");

function encodeData(value: Sockudo.ObjectData) {
  if ("json" in value) return { json: JSON.stringify(value.json) };
  if ("bytes" in value) return { bytes: Buffer.from(value.bytes).toString("base64") };
  return value;
}

function encodeOperation(op: Sockudo.ObjectOperation) {
  if ("mapCreate" in op) {
    const { semantics = "lww", entries } = op.mapCreate;
    if (semantics !== "lww") throw new Error("Unsupported map semantics");
    return {
      ...op,
      mapCreate: {
        semantics: 0,
        entries:
          entries &&
          Object.fromEntries(
            Object.entries(entries).map(([key, { data }]) => [key, { data: encodeData(data) }]),
          ),
      },
    };
  }
  if ("mapSet" in op)
    return { ...op, mapSet: { ...op.mapSet, value: encodeData(op.mapSet.value) } };
  return op;
}

function decodeFull(value: unknown): Sockudo.FullObject {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new TypeError("Invalid LiveObjects response");
  }
  const node = value as Record<string, any>;
  if (node.map) {
    node.map.semantics = node.map.semantics === "LWW" ? "lww" : "unknown";
    for (const key of Object.keys(node.map.entries ?? {})) {
      const entry = node.map.entries[key];
      entry.data = decodeFull(entry.data);
    }
  } else if (typeof node.bytes === "string") node.bytes = Buffer.from(node.bytes, "base64");
  else if (typeof node.json === "string") node.json = JSON.parse(node.json);
  return node as Sockudo.FullObject;
}

export class HttpObject implements Sockudo.HttpObject {
  constructor(
    private client: Pick<Client, "get" | "post">,
    private basePath: string,
  ) {}

  async get(params: Sockudo.ObjectGetParams & { compact: false }): Promise<Sockudo.FullObject>;
  async get(params?: Sockudo.ObjectGetParams): Promise<unknown>;
  async get({ objectId, ...params }: Sockudo.ObjectGetParams = {}) {
    if (objectId === "." || objectId === "..") throw new Error("Invalid object ID");
    const path = objectId ? this.basePath + "/" + encodeURIComponent(objectId) : this.basePath;
    const value = await (await this.client.get({ path, params })).json();
    return params.compact === false ? decodeFull(value) : value;
  }

  async publish(
    operation: Sockudo.ObjectOperation | Sockudo.ObjectOperation[],
  ): Promise<Sockudo.ObjectPublishResult> {
    const body = (Array.isArray(operation) ? operation : [operation]).map(encodeOperation);
    const response = await this.client.post({ path: this.basePath, body });
    return response.json() as Promise<Sockudo.ObjectPublishResult>;
  }

  async generateObjectId(create: Sockudo.ObjectCreate) {
    if ("mapCreate" in create === "counterCreate" in create)
      throw new Error("Expected mapCreate or counterCreate");
    const encoded = encodeOperation(create);
    const kind = "mapCreate" in create ? "map" : "counter";
    const initialValue = JSON.stringify(
      "mapCreate" in encoded
        ? encoded.mapCreate
        : "counterCreate" in encoded
          ? encoded.counterCreate
          : undefined,
    );
    if (!initialValue) throw new Error("Expected mapCreate or counterCreate");
    const nonce = crypto.randomBytes(12).toString("base64");
    const hash = crypto
      .createHash("sha256")
      .update(initialValue + ":" + nonce)
      .digest("base64url");
    return { objectId: kind + ":" + hash + "@" + Date.now(), initialValue, nonce };
  }
}
