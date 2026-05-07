// ═══════════════════════════════════════════════════════════════════
// Multiplayer Extension v2.0 — TurboWarp/Scratch  (English)
// Real-time multiplayer: positions, rooms, chat, custom data
//
// INSTALL: TurboWarp → Extensions → Custom Extension → load file
//
// REQUIRES: multiplayer_server.py  (ws://host:8765)
// No proxy needed — connect directly to the server.
//
// HOW IT WORKS:
//   Each player sends their X/Y position every frame.
//   The server broadcasts all positions to everyone in the room.
//   Custom data (score, hp, skin...) syncs the same way.
//
// BLOCKS:
//   ── Connection ──
//   [Connect [URL]]
//   [Join room [ROOM] as [NICK]]
//   [Disconnect]
//   <Connected?>
//   (My player ID)
//   (Current room)
//   (My nick)
//
//   ── Positions ──
//   [Send position x:[X] y:[Y]]
//   [Send position x:[X] y:[Y] extra:[DATA]]
//   (Player [ID] x)
//   (Player [ID] y)
//   (Player [ID] extra data)
//
//   ── Players ──
//   (Player count)
//   (Player list — comma separated)
//   (Player [N] ID)          ← Nth player in list
//   (Nick of player [ID])
//   [When player joins] ← hat
//   [When player leaves] ← hat
//   (Last joined player ID)
//   (Last left player ID)
//
//   ── Chat ──
//   [Send message [MSG]]
//   [Send private to [ID]: [MSG]]
//   <New message received?>
//   (Next message)            ← pops from queue
//   (Last message)
//   [Clear message queue]
//
//   ── Custom Data ──
//   [Send data [KEY] = [VAL]]
//   (Player [ID] data [KEY])
//   [Send bulk data [JSON]]
//   (My data [KEY])
//
//   ── Room ──
//   [List rooms]
//   (Room list)
//   (Players in room [ROOM])
//   [Kick player [ID]]        ← admin only
//
//   ── Ping ──
//   (Ping ms)
//   [Send ping]
// ═══════════════════════════════════════════════════════════════════
(function (Scratch) {
  "use strict";

  // ── State ──────────────────────────────────────────────
  let ws           = null;
  let connected    = false;
  let myId         = "";
  let myNick       = "";
  let myRoom       = "";
  let players      = {};    // id → {x, y, nick, extra, data:{}, ts}
  let playerCount  = 0;

  // Chat
  let msgQueue     = [];
  let lastMsg      = "";
  let newMsgFlag   = false;

  // Events
  let joinFlag     = false;
  let leaveFlag    = false;
  let lastJoined   = "";
  let lastLeft     = "";

  // Rooms
  let roomList     = "";

  // Ping
  let pingMs       = 0;
  let _pingStart   = 0;

  // ── WebSocket ───────────────────────────────────────────
  function connect(url) {
    if (ws) { try { ws.close(); } catch (_) {} }
    try { ws = new WebSocket(String(url)); } catch (e) { return; }

    ws.onopen    = () => { connected = true; };
    ws.onclose   = () => { connected = false; myId = ""; players = {}; playerCount = 0; };
    ws.onerror   = () => { connected = false; };
    ws.onmessage = e => {
      try { handle(JSON.parse(e.data)); } catch (_) {}
    };
  }

  function send(type, payload = {}) {
    if (ws?.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ type, ...payload }));
      return true;
    }
    return false;
  }

  // ── Message handler ─────────────────────────────────────
  function handle(msg) {
    switch (msg.type) {

      case "welcome":
        myId   = msg.id   || "";
        myNick = msg.nick || myNick;
        myRoom = msg.room || myRoom;
        break;

      case "room_state":
        players     = msg.players || {};
        playerCount = Object.keys(players).length;
        break;

      case "player_joined":
        players[msg.id] = { x: 0, y: 0, nick: msg.nick || msg.id, extra: "", data: {}, ...msg.data };
        playerCount     = Object.keys(players).length;
        lastJoined      = msg.id;
        joinFlag        = true;
        setTimeout(() => { joinFlag = false; }, 50);
        break;

      case "player_left":
        lastLeft = msg.id;
        delete players[msg.id];
        playerCount = Object.keys(players).length;
        leaveFlag   = true;
        setTimeout(() => { leaveFlag = false; }, 50);
        break;

      case "position":
        if (!players[msg.id]) players[msg.id] = { x: 0, y: 0, nick: msg.id, extra: "", data: {} };
        players[msg.id].x     = msg.x ?? 0;
        players[msg.id].y     = msg.y ?? 0;
        players[msg.id].extra = msg.extra ?? "";
        players[msg.id].ts    = Date.now();
        break;

      case "data":
        if (!players[msg.id]) players[msg.id] = { x: 0, y: 0, nick: msg.id, extra: "", data: {} };
        if (!players[msg.id].data) players[msg.id].data = {};
        players[msg.id].data[msg.key] = msg.value;
        break;

      case "bulk_data":
        if (!players[msg.id]) players[msg.id] = { x: 0, y: 0, nick: msg.id, extra: "", data: {} };
        Object.assign(players[msg.id].data, msg.data || {});
        break;

      case "message":
        msgQueue.push(`[${msg.nick || msg.from}]: ${msg.text}`);
        if (msgQueue.length > 100) msgQueue.shift();
        newMsgFlag = true;
        setTimeout(() => { newMsgFlag = false; }, 50);
        break;

      case "private":
        msgQueue.push(`[PM ${msg.nick || msg.from}]: ${msg.text}`);
        if (msgQueue.length > 100) msgQueue.shift();
        newMsgFlag = true;
        setTimeout(() => { newMsgFlag = false; }, 50);
        break;

      case "room_list":
        roomList = (msg.rooms || [])
          .map(r => `${r.name}:${r.players}`)
          .join(",");
        break;

      case "pong":
        pingMs = Date.now() - _pingStart;
        break;
    }
  }

  // ── Extension ───────────────────────────────────────────
  class MultiplayerExtension {
    getInfo() {
      return {
        id:     "multiplayerExt",
        name:   "Multiplayer",
        color1: "#1d4ed8",
        color2: "#1e40af",
        color3: "#1e3a8a",

        blocks: [

          // ── Connection ─────────────────────────────────
          { blockType: "label", text: "── Connection ──" },
          {
            opcode: "connect", blockType: "command",
            text: "Connect [URL]",
            arguments: { URL: { type: "string", defaultValue: "ws://localhost:8765" } }
          },
          {
            opcode: "joinRoom", blockType: "command",
            text: "Join room [ROOM] as [NICK]",
            arguments: {
              ROOM: { type: "string", defaultValue: "room1" },
              NICK: { type: "string", defaultValue: "Player1" },
            }
          },
          {
            opcode: "connectAndJoin", blockType: "command",
            text: "Connect [URL] room [ROOM] as [NICK]",
            arguments: {
              URL:  { type: "string", defaultValue: "ws://localhost:8765" },
              ROOM: { type: "string", defaultValue: "room1" },
              NICK: { type: "string", defaultValue: "Player1" },
            }
          },
          { opcode: "disconnect", blockType: "command", text: "Disconnect" },
          { opcode: "isConnected", blockType: "Boolean", text: "Connected?" },
          { opcode: "getMyId",     blockType: "reporter", text: "My player ID" },
          { opcode: "getMyNick",   blockType: "reporter", text: "My nick" },
          { opcode: "getMyRoom",   blockType: "reporter", text: "Current room" },

          // ── Positions ──────────────────────────────────
          { blockType: "label", text: "── Positions ──" },
          {
            opcode: "sendPosition", blockType: "command",
            text: "Send position x: [X] y: [Y]",
            arguments: {
              X: { type: "number", defaultValue: 0 },
              Y: { type: "number", defaultValue: 0 },
            }
          },
          {
            opcode: "sendPositionExtra", blockType: "command",
            text: "Send position x: [X] y: [Y] extra: [EXTRA]",
            arguments: {
              X:     { type: "number", defaultValue: 0 },
              Y:     { type: "number", defaultValue: 0 },
              EXTRA: { type: "string", defaultValue: "" },
            }
          },
          {
            opcode: "getPlayerX", blockType: "reporter",
            text: "Player [ID] x",
            arguments: { ID: { type: "string", defaultValue: "player2" } }
          },
          {
            opcode: "getPlayerY", blockType: "reporter",
            text: "Player [ID] y",
            arguments: { ID: { type: "string", defaultValue: "player2" } }
          },
          {
            opcode: "getPlayerExtra", blockType: "reporter",
            text: "Player [ID] extra",
            arguments: { ID: { type: "string", defaultValue: "player2" } }
          },
          {
            opcode: "getPlayerNick", blockType: "reporter",
            text: "Nick of player [ID]",
            arguments: { ID: { type: "string", defaultValue: "player2" } }
          },

          // ── Players ────────────────────────────────────
          { blockType: "label", text: "── Players ──" },
          { opcode: "getPlayerCount", blockType: "reporter", text: "Player count" },
          { opcode: "getPlayerList",  blockType: "reporter", text: "Player list (comma separated)" },
          {
            opcode: "getPlayerNthId", blockType: "reporter",
            text: "Player [N] ID",
            arguments: { N: { type: "number", defaultValue: 1 } }
          },
          {
            opcode: "isPlayerOnline", blockType: "Boolean",
            text: "Player [ID] is online?",
            arguments: { ID: { type: "string", defaultValue: "player2" } }
          },
          {
            opcode: "getPlayerAge", blockType: "reporter",
            text: "Seconds since last update from [ID]",
            arguments: { ID: { type: "string", defaultValue: "player2" } }
          },
          { opcode: "onPlayerJoin",  blockType: "hat",      text: "When player joins",  isEdgeActivated: false },
          { opcode: "onPlayerLeave", blockType: "hat",      text: "When player leaves", isEdgeActivated: false },
          { opcode: "getLastJoined", blockType: "reporter", text: "Last joined player ID" },
          { opcode: "getLastLeft",   blockType: "reporter", text: "Last left player ID" },

          // ── Chat ───────────────────────────────────────
          { blockType: "label", text: "── Chat ──" },
          {
            opcode: "sendMessage", blockType: "command",
            text: "Send message [MSG]",
            arguments: { MSG: { type: "string", defaultValue: "Hello!" } }
          },
          {
            opcode: "sendPrivate", blockType: "command",
            text: "Send private to [ID]: [MSG]",
            arguments: {
              ID:  { type: "string", defaultValue: "player2" },
              MSG: { type: "string", defaultValue: "Hi!" },
            }
          },
          { opcode: "hasNewMessage", blockType: "Boolean",  text: "New message received?" },
          { opcode: "getNextMessage", blockType: "reporter", text: "Next message (pop)" },
          { opcode: "getLastMessage", blockType: "reporter", text: "Last message" },
          { opcode: "clearMessages",  blockType: "command",  text: "Clear message queue" },
          { opcode: "getMessageCount",blockType: "reporter", text: "Messages in queue" },

          // ── Custom Data ─────────────────────────────────
          { blockType: "label", text: "── Custom Data ──" },
          {
            opcode: "sendData", blockType: "command",
            text: "Send data [KEY] = [VAL]",
            arguments: {
              KEY: { type: "string", defaultValue: "score" },
              VAL: { type: "string", defaultValue: "0" },
            }
          },
          {
            opcode: "sendBulkData", blockType: "command",
            text: "Send bulk data [JSON]",
            arguments: { JSON: { type: "string", defaultValue: '{"score":0,"hp":100}' } }
          },
          {
            opcode: "getPlayerData", blockType: "reporter",
            text: "Player [ID] data [KEY]",
            arguments: {
              ID:  { type: "string", defaultValue: "player2" },
              KEY: { type: "string", defaultValue: "score" },
            }
          },
          {
            opcode: "getMyData", blockType: "reporter",
            text: "My data [KEY]",
            arguments: { KEY: { type: "string", defaultValue: "score" } }
          },

          // ── Rooms ──────────────────────────────────────
          { blockType: "label", text: "── Rooms ──" },
          { opcode: "listRooms", blockType: "command", text: "Request room list" },
          { opcode: "getRoomList", blockType: "reporter", text: "Room list (name:count,...)" },
          {
            opcode: "getRoomPlayerCount", blockType: "reporter",
            text: "Players in room [ROOM]",
            arguments: { ROOM: { type: "string", defaultValue: "room1" } }
          },
          {
            opcode: "kickPlayer", blockType: "command",
            text: "Kick player [ID]",
            arguments: { ID: { type: "string", defaultValue: "player2" } }
          },

          // ── Ping ───────────────────────────────────────
          { blockType: "label", text: "── Ping ──" },
          { opcode: "sendPing", blockType: "command",  text: "Send ping" },
          { opcode: "getPing",  blockType: "reporter", text: "Ping (ms)" },
        ]
      };
    }

    // ── Connection ────────────────────────────────────────
    connect({ URL })    { connect(String(URL)); }
    joinRoom({ ROOM, NICK }) {
      myRoom = String(ROOM);
      myNick = String(NICK) || myNick;
      send("join", { room: myRoom, nick: myNick });
    }
    connectAndJoin({ URL, ROOM, NICK }) {
      connect(String(URL));
      // Delay join until WS open
      const tryJoin = (attempts = 0) => {
        if (ws?.readyState === WebSocket.OPEN) {
          myRoom = String(ROOM);
          myNick = String(NICK);
          send("join", { room: myRoom, nick: myNick });
        } else if (attempts < 20) {
          setTimeout(() => tryJoin(attempts + 1), 100);
        }
      };
      setTimeout(() => tryJoin(), 50);
    }
    disconnect() {
      if (ws) { ws.close(); ws = null; }
      connected = false;
    }
    isConnected()  { return connected; }
    getMyId()      { return myId; }
    getMyNick()    { return myNick; }
    getMyRoom()    { return myRoom; }

    // ── Positions ─────────────────────────────────────────
    sendPosition({ X, Y }) {
      send("position", { x: Number(X), y: Number(Y) });
      if (myId) {
        if (!players[myId]) players[myId] = { x: 0, y: 0, nick: myNick, extra: "", data: {} };
        players[myId].x = Number(X);
        players[myId].y = Number(Y);
      }
    }
    sendPositionExtra({ X, Y, EXTRA }) {
      send("position", { x: Number(X), y: Number(Y), extra: String(EXTRA) });
      if (myId) {
        if (!players[myId]) players[myId] = { x: 0, y: 0, nick: myNick, extra: "", data: {} };
        players[myId].x     = Number(X);
        players[myId].y     = Number(Y);
        players[myId].extra = String(EXTRA);
      }
    }
    getPlayerX({ ID })     { return players[String(ID)]?.x     ?? 0; }
    getPlayerY({ ID })     { return players[String(ID)]?.y     ?? 0; }
    getPlayerExtra({ ID }) { return players[String(ID)]?.extra ?? ""; }
    getPlayerNick({ ID })  { return players[String(ID)]?.nick  ?? String(ID); }

    // ── Players ───────────────────────────────────────────
    getPlayerCount()  { return playerCount; }
    getPlayerList()   { return Object.keys(players).join(","); }
    getPlayerNthId({ N }) {
      const list = Object.keys(players);
      const i    = Number(N) - 1;
      return i >= 0 && i < list.length ? list[i] : "";
    }
    isPlayerOnline({ ID }) { return String(ID) in players; }
    getPlayerAge({ ID }) {
      const ts = players[String(ID)]?.ts;
      return ts ? ((Date.now() - ts) / 1000).toFixed(1) : -1;
    }
    onPlayerJoin()   { return joinFlag; }
    onPlayerLeave()  { return leaveFlag; }
    getLastJoined()  { return lastJoined; }
    getLastLeft()    { return lastLeft; }

    // ── Chat ──────────────────────────────────────────────
    sendMessage({ MSG }) { send("message", { text: String(MSG) }); }
    sendPrivate({ ID, MSG }) { send("private", { to: String(ID), text: String(MSG) }); }
    hasNewMessage()  { return newMsgFlag || msgQueue.length > 0; }
    getNextMessage() {
      if (msgQueue.length > 0) lastMsg = msgQueue.shift();
      return lastMsg;
    }
    getLastMessage()  { return lastMsg; }
    clearMessages()   { msgQueue = []; lastMsg = ""; }
    getMessageCount() { return msgQueue.length; }

    // ── Custom data ───────────────────────────────────────
    sendData({ KEY, VAL }) {
      const k = String(KEY), v = String(VAL);
      send("data", { key: k, value: v });
      if (myId) {
        if (!players[myId]) players[myId] = { x: 0, y: 0, nick: myNick, extra: "", data: {} };
        if (!players[myId].data) players[myId].data = {};
        players[myId].data[k] = v;
      }
    }
    sendBulkData({ JSON: jsonStr }) {
      let data = {};
      try { data = JSON.parse(String(jsonStr)); } catch (_) {}
      send("bulk_data", { data });
      if (myId) {
        if (!players[myId]) players[myId] = { x: 0, y: 0, nick: myNick, extra: "", data: {} };
        Object.assign(players[myId].data, data);
      }
    }
    getPlayerData({ ID, KEY }) {
      return players[String(ID)]?.data?.[String(KEY)] ?? "";
    }
    getMyData({ KEY }) {
      return players[myId]?.data?.[String(KEY)] ?? "";
    }

    // ── Rooms ─────────────────────────────────────────────
    listRooms() { send("list_rooms"); }
    getRoomList() { return roomList; }
    getRoomPlayerCount({ ROOM }) {
      const entry = roomList.split(",").find(r => r.startsWith(String(ROOM) + ":"));
      return entry ? parseInt(entry.split(":")[1]) || 0 : 0;
    }
    kickPlayer({ ID }) { send("kick", { target: String(ID) }); }

    // ── Ping ──────────────────────────────────────────────
    sendPing() { _pingStart = Date.now(); send("ping"); }
    getPing()  { return pingMs; }
  }

  Scratch.extensions.register(new MultiplayerExtension());

})(Scratch);
