const assert = require("node:assert/strict");
const nock = require("nock").default;
const Sockudo = require("../../../dist/sockudo");

describe("channel.object", () => {
  it("encodes batches, signs the request and decodes typed data", async () => {
    const object = new Sockudo({ appId: 999, key: "key", secret: "secret" }).channel("room").object;
    const base = "/apps/999/channels/room/object";
    const scope = nock("http://localhost")
      .post(base, [
        {
          path: "item",
          mapCreate: { semantics: 0, entries: { key: { data: { bytes: "AQI=" } } } },
        },
      ])
      .query((q) => !!q.auth_signature && !!q.body_md5)
      .reply(200, { objectIds: ["root"] })
      .get(base + "/root")
      .query((q) => q.compact === "false" && q.path === "item&+#")
      .reply(200, { json: "[123]" });
    const result = await object.publish({
      path: "item",
      mapCreate: { entries: { key: { data: { bytes: Buffer.from([1, 2]) } } } },
    });
    assert.deepEqual(
      await object.get({ objectId: result.objectIds[0], path: "item&+#", compact: false }),
      { json: [123] },
    );
    scope.done();
    const id = await object.generateObjectId({ counterCreate: { count: 5 } });
    assert.match(id.objectId, /^counter:[\w-]{43}@\d+$/);
    assert.deepEqual(JSON.parse(id.initialValue), { count: 5 });
  });
});
