#!/usr/bin/env python3
"""
Multiplayer Server v2.0 — port 8765
Matches multiplayer_extension.js protocol exactly.

PROTOCOL client→server:
  join       {room, nick}
  position   {x, y, extra?}
  data       {key, value}
  bulk_data  {data:{}}
  message    {text}
  private    {to, text}
  list_rooms {}
  kick       {target}
  ping       {}

PROTOCOL server→client:
  welcome      {id, nick, room}
  room_state   {players:{id:{x,y,nick,extra,data}}}
  player_joined{id, nick, data}
  player_left  {id, nick}
  position     {id, x, y, extra}
  data         {id, key, value}
  bulk_data    {id, data}
  message      {from, nick, text, ts}
  private      {from, nick, text, ts}
  room_list    {rooms:[{name, players}]}
  pong         {}
  kicked       {reason}

RUN:
  pip install websockets
  python multiplayer_server.py
  # Or via proxy:  ws://HOST:9000/mp
"""
import asyncio, json, logging, time, uuid, os
from logging.handlers import RotatingFileHandler
from pathlib import Path

try:
    import websockets
except ImportError:
    print("pip install websockets"); raise SystemExit(1)

# ── Config ────────────────────────────────────────────────
def _cfg():
    for p in [Path("config.json"), Path(__file__).parent/"config.json"]:
        if p.exists():
            try: return json.loads(p.read_text(encoding="utf-8")).get("multiplayer",{})
            except: pass
    return {}
_c = _cfg()
HOST        = os.environ.get("MP_HOST",         _c.get("host",        "0.0.0.0"))
PORT        = int(os.environ.get("MP_PORT",      _c.get("port",        8765)))
HUB_URL     = os.environ.get("HUB_URL",          _c.get("hub_url",     "ws://localhost:1000"))
MAX_PLAYERS = int(os.environ.get("MP_MAX_PLAYERS",_c.get("max_players", 0)))
START       = time.time()

_fmt = logging.Formatter("%(asctime)s  %(levelname)-8s  %(message)s", datefmt="%H:%M:%S")
_ch  = logging.StreamHandler(); _ch.setFormatter(_fmt)
_fh  = RotatingFileHandler("multiplayer.log", maxBytes=5*1024*1024, backupCount=3, encoding="utf-8"); _fh.setFormatter(_fmt)
logging.basicConfig(level=logging.INFO, handlers=[_ch, _fh])
log = logging.getLogger("mp")

rooms:   dict = {}   # room → {ws: info}
players: dict = {}   # ws   → info
hub_ws = None

async def send_to(ws, p):
    try: await ws.send(json.dumps(p, ensure_ascii=False))
    except: pass

async def bcast(room, p, exclude=None):
    for ws in list(rooms.get(room, {})):
        if ws is exclude: continue
        await send_to(ws, p)

def snap(info):
    return {"x":info.get("x",0),"y":info.get("y",0),"nick":info.get("nick",""),
            "extra":info.get("extra",""),"data":info.get("data",{})}

async def hub_send(p):
    if hub_ws:
        try: await hub_ws.send(json.dumps(p))
        except: pass

async def hub_loop():
    global hub_ws
    while True:
        try:
            async with websockets.connect(HUB_URL) as ws:
                hub_ws = ws
                await ws.send(json.dumps({"type":"register","name":"mp","port":PORT,"version":"2.0"}))
                log.info("  Hub: connected")
                async for raw in ws:
                    try:
                        m = json.loads(raw)
                        if m.get("type")=="kick_player":
                            await _kick(m.get("target",""), m.get("reason","Kicked"))
                    except: pass
        except Exception as e: log.warning(f"  Hub: {e} — retry 5s")
        finally: hub_ws = None
        await asyncio.sleep(5)

async def _kick(target_id, reason="Kicked"):
    for ws, info in list(players.items()):
        if info.get("id")==target_id:
            await send_to(ws, {"type":"kicked","reason":reason})
            try: await ws.close()
            except: pass
            return

async def handle(ws):
    pid  = str(uuid.uuid4())[:12]
    nick = f"Player_{pid[:4]}"
    room = ""
    info = {"id":pid,"nick":nick,"room":"","x":0,"y":0,"extra":"","data":{},"joined_at":time.time()}
    players[ws] = info
    log.info(f"+ {ws.remote_address}  id={pid}")
    try:
        async for raw in ws:
            try: msg = json.loads(raw)
            except: continue
            t = msg.get("type","")

            if t=="join":
                new_room = str(msg.get("room","default")).strip()[:64]
                new_nick = str(msg.get("nick",nick)).strip()[:32] or nick
                if room and room in rooms:
                    rooms[room].pop(ws,None)
                    if not rooms[room]: del rooms[room]
                    await bcast(room,{"type":"player_left","id":pid,"nick":nick})
                room=new_room; nick=new_nick
                info.update({"room":room,"nick":nick,"x":0,"y":0,"extra":"","data":{}})
                if MAX_PLAYERS>0 and len(rooms.get(room,{}))>=MAX_PLAYERS:
                    await send_to(ws,{"type":"error","message":"Room is full"}); continue
                if room not in rooms: rooms[room]={}
                rooms[room][ws]=info
                await send_to(ws,{"type":"welcome","id":pid,"nick":nick,"room":room})
                await send_to(ws,{"type":"room_state","room":room,
                    "players":{i["id"]:snap(i) for i in rooms[room].values()}})
                await bcast(room,{"type":"player_joined","id":pid,"nick":nick,"data":snap(info)},exclude=ws)
                log.info(f"  [{room}] +{nick} ({len(rooms[room])} players)")
                await hub_send({"type":"update_stats","clients":len(players),"meta":{"rooms":len(rooms)}})

            elif t=="position" and room:
                x=float(msg.get("x",0)); y=float(msg.get("y",0)); extra=str(msg.get("extra",""))[:128]
                info.update({"x":x,"y":y,"extra":extra})
                await bcast(room,{"type":"position","id":pid,"x":x,"y":y,"extra":extra},exclude=ws)

            elif t=="data" and room:
                k=str(msg.get("key",""))[:64]; v=str(msg.get("value",""))[:512]
                if not k: continue
                info["data"][k]=v
                await bcast(room,{"type":"data","id":pid,"key":k,"value":v},exclude=ws)
                await hub_send({"type":"player_data","key":k,"value":v,
                    "player":{"nick":nick,"room":room,"player_id":pid}})

            elif t=="bulk_data" and room:
                data=msg.get("data",{})
                if not isinstance(data,dict): continue
                data={str(k)[:64]:str(v)[:512] for k,v in list(data.items())[:20]}
                info["data"].update(data)
                await bcast(room,{"type":"bulk_data","id":pid,"data":data},exclude=ws)

            elif t=="message" and room:
                text=str(msg.get("text",""))[:512]
                if text: await bcast(room,{"type":"message","from":pid,"nick":nick,"text":text,"ts":round(time.time(),3)})

            elif t=="private":
                to=str(msg.get("to","")); text=str(msg.get("text",""))[:512]
                if to and text:
                    for tws,ti in players.items():
                        if ti.get("id")==to:
                            await send_to(tws,{"type":"private","from":pid,"nick":nick,"text":text,"ts":round(time.time(),3)}); break

            elif t=="list_rooms":
                await send_to(ws,{"type":"room_list","rooms":[{"name":r,"players":len(m)} for r,m in rooms.items()]})

            elif t=="kick":
                await _kick(str(msg.get("target","")), "Kicked by player")

            elif t=="ping":
                await send_to(ws,{"type":"pong"})

    except websockets.exceptions.ConnectionClosed: pass
    except Exception as e: log.error(f"  Error {pid}: {e}", exc_info=True)
    finally:
        players.pop(ws,None)
        if room and room in rooms:
            rooms[room].pop(ws,None)
            if not rooms[room]: del rooms[room]
            await bcast(room,{"type":"player_left","id":pid,"nick":nick})
        await hub_send({"type":"update_stats","clients":len(players),"meta":{"rooms":len(rooms)}})
        log.info(f"- {ws.remote_address}  {nick}")

async def stats_loop():
    while True:
        await asyncio.sleep(30)
        log.info(f"  Players:{len(players)}  Rooms:{len(rooms)}  Uptime:{int(time.time()-START)}s")

async def main():
    log.info("="*56)
    log.info("  Multiplayer Server  v2.0")
    log.info(f"  ws://{HOST}:{PORT}  →  proxy path: /mp")
    log.info(f"  Hub:{HUB_URL}  MaxPlayers/room:{MAX_PLAYERS or 'unlimited'}")
    log.info("="*56)
    async with websockets.serve(handle, HOST, PORT):
        await asyncio.gather(asyncio.Future(), stats_loop(), hub_loop())

if __name__=="__main__":
    try: asyncio.run(main())
    except KeyboardInterrupt: log.info("Stopped.")
