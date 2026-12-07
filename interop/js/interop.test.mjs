// Interoperability tests: the official socket.io-client against socket.io-go servers.
// Started by ../interop_test.go, which provides the server URLs. See that file for how to run them.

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
  recordForeignPackets,
  waitFor,
  wasRecovered,
} from "./helpers.mjs";

const SERVER_A = mustEnv("SERVER_A_URL"); // recovery enabled, shares a stream with B
const SERVER_B = mustEnv("SERVER_B_URL"); // recovery enabled, shares a stream with A
const SERVER_NO_RECOVERY = mustEnv("SERVER_NO_RECOVERY_URL");

afterEach(closeAllSockets);


test("acknowledges an event with JSON data", async () => {
  const { socket } = await connect(SERVER_A);
  const data = { text: "xin chào", number: 42, list: [1, "two", null], nested: { ok: true } };
  const reply = await socket.timeout(TIMEOUT).emitWithAck("echo", data);
  assert.deepEqual(reply, data);
});

test("acknowledges an event with binary data", async () => {
  const { socket } = await connect(SERVER_A);
  const data = Buffer.from([0, 1, 2, 127, 128, 255]);
  const reply = await socket.timeout(TIMEOUT).emitWithAck("echo-binary", data);
  assert.ok(Buffer.from(reply).equals(data), `got ${Buffer.from(reply).toString("hex")}`);
});

test("works with the polling transport only", async () => {
  const { socket } = await connect(SERVER_A, { transports: ["polling"] });
  const reply = await socket.timeout(TIMEOUT).emitWithAck("echo", "polling");
  assert.equal(reply, "polling");
});

test("broadcasts reach clients connected to another node", async () => {
  const { socket: onA } = await connect(SERVER_A);
  const { socket: onB } = await connect(SERVER_B);

  const receivedOnA = nextEvent(onA, "news");
  const receivedOnB = nextEvent(onB, "news");
  await broadcast(onB, "news", "hello");

  assert.equal((await receivedOnA)[0], "hello");
  assert.equal((await receivedOnB)[0], "hello");
});

test("room broadcasts only reach members, across nodes", async () => {
  const { socket: member } = await connect(SERVER_A);
  const { socket: outsider } = await connect(SERVER_A);
  const { socket: sender } = await connect(SERVER_B);
  await member.timeout(TIMEOUT).emitWithAck("join", "room1");

  const received = nextEvent(member, "room-news");
  const outsiderSilent = expectNoEvent(outsider, "room-news");
  await broadcast(sender, "room-news", "for room1", "room1");

  assert.equal((await received)[0], "for room1");
  await outsiderSilent;
});

test("namespaces are isolated, across nodes", async () => {
  const { socket: adminOnA } = await connect(SERVER_A + "/admin");
  const { socket: rootOnA } = await connect(SERVER_A);
  const { socket: adminOnB } = await connect(SERVER_B + "/admin");
  const leakedToRoot = recordForeignPackets(rootOnA);
  const leakedToAdmin = recordForeignPackets(adminOnA);

  const received = nextEvent(adminOnA, "admin-news");
  const rootSilent = expectNoEvent(rootOnA, "admin-news");
  await broadcast(adminOnB, "admin-news", "secret");
  assert.equal((await received)[0], "secret");
  await rootSilent;

  const { socket: rootOnB } = await connect(SERVER_B);
  const rootReceived = nextEvent(rootOnA, "root-news");
  const adminSilent = expectNoEvent(adminOnA, "root-news");
  await broadcast(rootOnB, "root-news", "public");
  assert.equal((await rootReceived)[0], "public");
  await adminSilent;

  // Not even sent over the wire.
  assert.deepEqual(leakedToRoot, []);
  assert.deepEqual(leakedToAdmin, []);
});

test("event arguments are unchanged when connection state recovery is disabled", async () => {
  const { socket } = await connect(SERVER_NO_RECOVERY);
  const received = nextEvent(socket, "news");
  await broadcast(socket, "news", "hello");
  assert.deepEqual(await received, ["hello"]);
});

test("an offset is appended to broadcasts when connection state recovery is enabled", async () => {
  const { socket } = await connect(SERVER_A);
  const received = nextEvent(socket, "news");
  await broadcast(socket, "news", "hello");

  const args = await received;
  assert.equal(args.length, 2);
  assert.equal(args[0], "hello");
  assert.equal(typeof args[1], "string");
  // The client keeps the last offset to recover the session later.
  assert.equal(socket._lastOffset, args[1]);
});

test("recovers the session on the same node after the transport closes", async () => {
  const { socket } = await connect(SERVER_A, { reconnectionDelay: 1000, reconnectionDelayMax: 1000 });
  const { socket: sender } = await connect(SERVER_B);
  assert.equal(socket.recovered, false);

  const messages = [];
  socket.on("msg", (data) => messages.push(data));
  await broadcast(sender, "msg", "1");
  await waitFor(() => messages.length === 1, `message "1"`);

  // Closing the Engine.IO connection (not the Socket.IO socket) is a recoverable disconnection:
  // the server persists the session, and the client reconnects by itself.
  const disconnected = nextEvent(socket, "disconnect");
  socket.io.engine.close();
  await disconnected;

  // Sent while the client is disconnected.
  await broadcast(sender, "msg", "2");
  await broadcast(sender, "msg", "3");

  await nextEvent(socket, "connect", 5000);
  assert.equal(socket.recovered, true);

  await waitFor(() => messages.length >= 3, "the missed messages");
  await sleep(SILENCE);
  // "1" must not be delivered twice.
  assert.deepEqual(messages, ["1", "2", "3"]);
});

test("recovers the session on another node", async () => {
  const { socket } = await connect(SERVER_A, { reconnection: false });
  const { socket: sender } = await connect(SERVER_B);

  const first = nextEvent(socket, "msg");
  await broadcast(sender, "msg", "1");
  await first;

  const { _pid: pid, _lastOffset: offset } = socket;
  assert.ok(pid, "the server should send a private session ID");
  assert.ok(offset, "the client should have recorded the last offset");

  const disconnected = nextEvent(socket, "disconnect");
  socket.io.engine.close();
  await disconnected;
  // Let node A persist the session.
  await sleep(300);

  await broadcast(sender, "msg", "2");

  // Reconnect to the other node with the recovery data, as the client would to the same URL.
  const messages = [];
  const resumed = newSocket(SERVER_B, { auth: { pid, offset } });
  resumed.on("msg", (data) => messages.push(data));
  const welcome = nextEvent(resumed, "welcome");
  resumed.connect();

  assert.equal(wasRecovered(await welcome), true, "node B should restore the session persisted by node A");
  await waitFor(() => messages.length >= 1, "the missed message");
  await sleep(SILENCE);
  assert.deepEqual(messages, ["2"]);
});
