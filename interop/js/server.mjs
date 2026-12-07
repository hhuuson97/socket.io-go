// A server built with the official socket.io package. It prints "LISTENING <port>" once it's ready.
//
// Used by:
//   - ../js_server_test.go, to test the Go client against it
//   - ../cluster_test.go, as a node of a cluster with Go servers: if REDIS_URL is set, it uses
//     @socket.io/redis-streams-adapter with the stream STREAM_NAME

import { createServer } from "node:http";
import { Server } from "socket.io";

const httpServer = createServer();
const io = new Server(httpServer, {
  connectionStateRecovery: {
    maxDisconnectionDuration: 60_000,
    skipMiddlewares: true,
  },
});

let redisClient;
if (process.env.REDIS_URL) {
  const { createClient } = await import("redis");
  const { createAdapter } = await import("@socket.io/redis-streams-adapter");
  redisClient = createClient({ url: process.env.REDIS_URL });
  redisClient.on("error", (err) => console.error("redis error:", err.message));
  await redisClient.connect();
  io.adapter(createAdapter(redisClient, { streamName: process.env.STREAM_NAME, blockTimeInMs: 100 }));
}

function setupNamespace(nsp) {
  nsp.on("connection", (socket) => {
    // Lets the client know whether its session was restored.
    socket.emit("welcome", { recovered: socket.recovered });

    socket.on("echo", (data, ack) => ack(data));

    socket.on("echo-binary", (data, ack) => ack(data));

    socket.on("join", (room, ack) => {
      socket.join(room);
      ack();
    });

    // Broadcasts event(data) to the whole namespace, or to a room if room is not empty.
    socket.on("broadcast", (room, event, data, ack) => {
      (room ? nsp.to(room) : nsp).emit(event, data);
      ack();
    });

    // Like broadcast, with binary data.
    socket.on("broadcast-binary", (room, event, data, ack) => {
      (room ? nsp.to(room) : nsp).emit(event, data);
      ack();
    });

    // Makes every socket of the cluster join the room.
    socket.on("sockets-join", (room, ack) => {
      nsp.socketsJoin(room);
      ack();
    });

    // Disconnects every socket of the cluster in the room.
    socket.on("disconnect-room", (room, ack) => {
      ack();
      nsp.in(room).disconnectSockets();
    });

    // Server-to-client acknowledgement: asks the client a question and acks the client's answer back.
    socket.on("ask", (question, ack) => {
      socket.timeout(3000).emit("question", question, (err, answer) => {
        ack(err ? `error: ${err.message}` : answer);
      });
    });

    // Closes the underlying connection: a recoverable disconnection ("forced close").
    socket.on("drop-me", () => socket.conn.close());
  });
}

setupNamespace(io.of("/"));
setupNamespace(io.of("/admin"));

httpServer.listen(0, "127.0.0.1", () => {
  console.log(`LISTENING ${httpServer.address().port}`);
});

// Exit when the Go test (our parent) closes stdin.
process.stdin.on("end", async () => {
  io.close();
  await redisClient?.quit().catch(() => {});
  process.exit(0);
});
process.stdin.resume();
