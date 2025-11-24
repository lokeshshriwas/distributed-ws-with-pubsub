import { WebSocketServer, WebSocket } from "ws";
import { v4 as uuidv4 } from "uuid";
import redis from "redis";

const subscriptionClient = redis.createClient();
subscriptionClient.connect();

const publisherClient = redis.createClient();
publisherClient.connect();

const wss = new WebSocketServer({ port: 3000 });

interface Subscription {
  ws: WebSocket;
  rooms: string[];
}

const subscriptions: Record<string, Subscription> = {};

wss.on("connection", (ws) => {
  const userId = uuidv4();

  subscriptions[userId] = {
    ws,
    rooms: [],
  };

  ws.on("error", console.error);

  ws.on("close", () => {
    const rooms = subscriptions[userId]?.rooms ?? [];
    delete subscriptions[userId];

    rooms.forEach((roomId) => {
      if (lastPersonLeftRoom(roomId)) {
        subscriptionClient.unsubscribe(roomId);
        console.log("Unsubscribing from", roomId);
      }
    });
  });

  ws.on("message", (data) => {
    let parsedData;
    try {
      parsedData = JSON.parse(data.toString());
    } catch {
      console.error("Invalid JSON");
      return;
    }

    if (parsedData.type === "subscribe") {
      subscriptions[userId]!.rooms.push(parsedData.roomId);
      const roomId = parsedData.roomId;

      if (firstPersonJoinedRoom(roomId)) {
        console.log("Subscribing to", roomId);
        subscriptionClient.subscribe(roomId, (message, channel) => {
          Object.values(subscriptions)
            .filter((sub) => sub.rooms.includes(roomId))
            .forEach((sub) => sub.ws.send(message));
        });
      }
    }

    if (parsedData.type === "unsubscribe") {
      const roomId = parsedData.roomId;
      subscriptions[userId]!.rooms = subscriptions[userId]!.rooms.filter(
        (room) => room !== roomId
      );
      if (lastPersonLeftRoom(roomId)) {
        console.log("Unsubscribing from", roomId);
        subscriptionClient.unsubscribe(roomId);
      }
    }

    if (parsedData.type === "sendMessage") {
      // Object.values(subscriptions)
      //   .filter(sub => sub.rooms.includes(parsedData.roomId))
      //   .forEach(sub => sub.ws.send(parsedData.message));

      const roomId = parsedData.roomId;
      const message = parsedData.message;
      publisherClient.publish(
        roomId,
        JSON.stringify({
          type: "sendMessage",
          roomId: roomId,
          message,
        })
      );
    }

    console.log("Received:", data.toString());
  });

  ws.send("Connected!");
});

function firstPersonJoinedRoom(roomId: string) {
  const count = Object.values(subscriptions).filter((sub) =>
    sub.rooms.includes(roomId)
  ).length;

  return count === 1;
}

function lastPersonLeftRoom(roomId: string) {
  return Object.values(subscriptions).every(
    (sub) => !sub.rooms.includes(roomId)
  );
}
