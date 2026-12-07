// A cluster made of a socket.io-go server and a Node.js server (server.mjs with @socket.io/redis-streams-adapter)
// sharing a Redis stream, tested with the official socket.io-client.
// Started by ../cluster_test.go, which provides the server URLs.

import { test, afterEach } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import {
  SILENCE,
  TIMEOUT,
  broadcast,
  closeAllSockets,
  connect,
  expectNoEvent,
  mustEnv,
  newSocket,
  nextEvent,
  waitFor,
  wasRecovered,
} from "./helpers.mjs";

const GO = mustEnv("GO_SERVER_URL");
const NODE = mustEnv("NODE_SERVER_URL");

// The offset of a packet is the ID of its entry in the Redis stream.
const STREAM_ID = /^[0-9]+-[0-9]+$/;

afterEach(closeAllSockets);

for (const [from, to] of [
  ["Go", "Node.js"],
  ["Node.js", "Go"],
]) {
  const senderURL = from === "Go" ? GO : NODE;
  const receiverURL = to === "Go" ? GO : NODE;

  test(`broadcasts from the ${from} server reach clients of the ${to} server`, async () => {
    const { socket: receiver } = await connect(receiverURL);
    const { socket: sender } = await connect(senderURL);

    const received = nextEvent(receiver, "news");
    const local = nextEvent(sender, "news");
    await broadcast(sender, "news", "hello");

    const [data, offset] = await received;
    assert.equal(data, "hello");
    assert.match(offset, STREAM_ID);
    // Both servers append the same offset: the ID of the stream entry.
    assert.deepEqual(await local, ["hello", offset]);
  });

  test(`binary broadcasts from the ${from} server reach clients of the ${to} server`, async () => {
    const { socket: receiver } = await connect(receiverURL);
    const { socket: sender } = await connect(senderURL);

    const data = Buffer.from([0, 1, 2, 127, 128, 255]);
    const received = nextEvent(receiver, "bin");
    await sender.timeout(TIMEOUT).emitWithAck("broadcast-binary", "", "bin", data);

    const [payload, offset] = await received;
    assert.ok(Buffer.from(payload).equals(data), `got ${Buffer.from(payload).toString("hex")}`);
    assert.match(offset, STREAM_ID);
  });

  test(`room broadcasts from the ${from} server only reach members on the ${to} server`, async () => {
    const { socket: member } = await connect(receiverURL);
    const { socket: outsider } = await connect(receiverURL);
    const { socket: sender } = await connect(senderURL);
    await member.timeout(TIMEOUT).emitWithAck("join", "room1");

    const received = nextEvent(member, "room-news");
    await broadcast(sender, "room-news", "for room1", "room1");
    assert.equal((await received)[0], "for room1");
    await expectNoEvent(outsider, "room-news");
  });

  test(`socketsJoin on the ${from} server applies to sockets of the ${to} server`, async () => {
    const { socket: target } = await connect(receiverURL);
    const { socket: sender } = await connect(senderURL);
    await sender.timeout(TIMEOUT).emitWithAck("sockets-join", "everyone");
    // The join is applied asynchronously on the other server.
    await sleep(300);

    const received = nextEvent(target, "joined-news");
    await broadcast(sender, "joined-news", "hi", "everyone");
    assert.equal((await received)[0], "hi");
  });

  test(`disconnectSockets on the ${from} server applies to sockets of the ${to} server`, async () => {
    const { socket: target } = await connect(receiverURL, { reconnection: false });
    const { socket: sender } = await connect(senderURL);
    await target.timeout(TIMEOUT).emitWithAck("join", "doomed");

    const disconnected = nextEvent(target, "disconnect");
    await sender.timeout(TIMEOUT).emitWithAck("disconnect-room", "doomed");
    assert.equal((await disconnected)[0], "io server disconnect");
  });

  test(`a session persisted by the ${from} server is restored by the ${to} server`, async () => {
    const { socket } = await connect(senderURL, { reconnection: false });
    const { socket: other } = await connect(receiverURL);
    await socket.timeout(TIMEOUT).emitWithAck("join", "recovery-room");

    const first = nextEvent(socket, "msg");
    await broadcast(other, "msg", "1");
    await first;

    const { id, _pid: pid, _lastOffset: offset } = socket;
    assert.ok(pid, "the server should send a private session ID");
    assert.match(offset, STREAM_ID);

    const disconnected = nextEvent(socket, "disconnect");
    socket.io.engine.close();
    await disconnected;
    // Let the server persist the session.
    await sleep(300);

    // Missed while disconnected, sent by both servers.
    await broadcast(other, "msg", "2");
    await broadcast(other, "msg", "3", "recovery-room");
    await broadcast(other, "msg", "not for us", "another-room");

    // Reconnect to the other server with the recovery data, as the client would to the same URL.
    const messages = [];
    const resumed = newSocket(receiverURL, { auth: { pid, offset } });
    resumed.on("msg", (data) => messages.push(data));
    const welcome = nextEvent(resumed, "welcome");
    resumed.connect();

    assert.equal(wasRecovered(await welcome), true, `the ${to} server should restore the session`);
    await waitFor(() => messages.length >= 2, "the missed messages");
    await sleep(SILENCE);
    assert.deepEqual(messages, ["2", "3"]);
    assert.equal(resumed.id, id, "the socket ID should be restored");
  });
}

test("namespaces are isolated across servers", async () => {
  const { socket: root } = await connect(NODE);
  const { socket: admin } = await connect(NODE + "/admin");
  const { socket: sender } = await connect(GO + "/admin");

  const received = nextEvent(admin, "admin-news");
  await broadcast(sender, "admin-news", "secret");
  assert.equal((await received)[0], "secret");
  await expectNoEvent(root, "admin-news");
});
