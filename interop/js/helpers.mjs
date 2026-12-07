// Helpers shared by the JS test files.

import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { io } from "socket.io-client";

export function mustEnv(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} is not set; run these tests through go test (see ../interop_test.go)`);
  }
  return value;
}

// The payload of the "welcome" event: a boolean (Go servers) or {recovered} (js/server.mjs).
export function wasRecovered([payload]) {
  return typeof payload === "object" && payload !== null ? payload.recovered : payload;
}

export const TIMEOUT = 3000;
// How long to wait before concluding that an event was not received.
export const SILENCE = 500;

// Sockets are closed after every test: open sockets keep the process alive,
// and on Node 18 a top-level after() hook only runs once the event loop is empty.
// Every test file must call afterEach(closeAllSockets).
const allSockets = [];
export function closeAllSockets() {
  allSockets.forEach((socket) => socket.disconnect());
  allSockets.length = 0;
}

// Creates a socket (not connected) that is closed after the test.
export function newSocket(url, opts = {}) {
  const socket = io(url, { forceNew: true, autoConnect: false, ...opts });
  allSockets.push(socket);
  return socket;
}

// Connects and resolves once connected, with the payload of the server's "welcome" event
// (whether the server restored the session).
export async function connect(url, opts = {}) {
  const socket = newSocket(url, opts);
  const welcome = nextEvent(socket, "welcome");
  socket.connect();
  await new Promise((resolve, reject) => {
    socket.once("connect", resolve);
    socket.once("connect_error", reject);
  });
  return { socket, serverRecovered: wasRecovered(await welcome) };
}

export function nextEvent(socket, event, timeout = TIMEOUT) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      socket.off(event, listener);
      reject(new Error(`timed out waiting for "${event}"`));
    }, timeout);
    const listener = (...args) => {
      clearTimeout(timer);
      resolve(args);
    };
    socket.once(event, listener);
  });
}

export async function expectNoEvent(socket, event) {
  let received;
  const listener = (...args) => (received = args);
  socket.on(event, listener);
  await sleep(SILENCE);
  socket.off(event, listener);
  assert.equal(received, undefined, `unexpected "${event}": ${JSON.stringify(received)}`);
}

export async function waitFor(condition, description) {
  const deadline = Date.now() + TIMEOUT;
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error(`timed out waiting for ${description}`);
    }
    await sleep(20);
  }
}

// Records every packet the connection receives for another namespace than the socket's.
// The client silently drops such packets, so this is the only way to see them on the wire.
export function recordForeignPackets(socket) {
  const packets = [];
  socket.io.on("packet", (packet) => {
    if (packet.nsp !== socket.nsp) {
      packets.push(packet);
    }
  });
  return packets;
}

// Asks the server to broadcast event(data) to the namespace (or to a room). Resolves once it's published.
export function broadcast(socket, event, data, room = "") {
  return socket.timeout(TIMEOUT).emitWithAck("broadcast", room, event, data);
}
