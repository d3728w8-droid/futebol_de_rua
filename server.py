import asyncio
import base64
import json
import os
import secrets
import string
import time
import unicodedata
from pathlib import Path

from aiohttp import web, WSMsgType

ROOT = Path(__file__).resolve().parent
rooms = {}
DEFAULT = dict(goals=3, minutes=0, goalType="small")



# Presence is shared by every room in this server process.
names = {}
tickets = {}


class Presence:
    def __init__(self, name):
        self.name = name
        self.key = name.casefold()
        self.ticket = secrets.token_urlsafe(32)
        self.socket = self.game = self.expiry = None

    def expire(self):
        if self.socket is None and self.game is None:
            names.pop(self.key, None)
            tickets.pop(self.ticket, None)

    def disconnected(self):
        if self.socket is None and self.game is None:
            if self.expiry:
                self.expiry.cancel()
            self.expiry = asyncio.get_running_loop().call_later(30, self.expire)


async def presence(request):
    ws = web.WebSocketResponse(heartbeat=15, max_msg_size=1024)
    await ws.prepare(request)
    identity = None
    leaving = False
    try:
        data = await asyncio.wait_for(ws.receive_json(), 15)
        if not isinstance(data, dict) or not isinstance(data.get("name"), str):
            raise ValueError("Digite seu apelido.")
        name = unicodedata.normalize("NFC", data["name"].strip())
        if not (1 <= len(name) <= 7 and name.isalpha()):
            raise ValueError("Use de 1 a 7 letras.")
        previous_socket = None
        record = names.get(name.casefold())
        if record is not None:
            if record.ticket != data.get("ticket"):
                raise ValueError("Esse apelido já está em uso. Escolha outro.")
            previous_socket = record.socket
        else:
            record = Presence(name)
            names[record.key] = tickets[record.ticket] = record
        identity = record
        if record.expiry:
            record.expiry.cancel()
        record.socket = ws
        if previous_socket is not None and not previous_socket.closed:
            tickets.pop(record.ticket, None)
            record.ticket = secrets.token_urlsafe(32)
            tickets[record.ticket] = record
            asyncio.create_task(previous_socket.close())
        await ws.send_json(dict(name=record.name, ticket=record.ticket))
        async for msg in ws:
            if msg.type == WSMsgType.TEXT and msg.data == "leave":
                leaving = True
            break
    except (ValueError, TypeError, asyncio.TimeoutError) as exc:
        await ws.send_json(dict(error=str(exc) or "Tente novamente."))
    finally:
        if identity and identity.socket is ws:
            identity.socket = None
            identity.disconnected()
            if leaving and identity.game is None:
                if identity.expiry:
                    identity.expiry.cancel()
                identity.expire()
    return ws


class Player:
    def __init__(self, ws):
        self.ws = ws
        self.identity = None
        self.room = None
        self.team = None
        self.slot = None
        self.out = asyncio.Queue(64)
        self.latest = None
        self.wake = asyncio.Event()
        self.ready = False

    def send(self, data):
        if isinstance(data, bytes):
            self.latest = data
        elif not self.out.full():
            self.out.put_nowait(data)
        else:
            asyncio.create_task(self.ws.close())
        self.wake.set()

    async def writer(self):
        while True:
            await self.wake.wait()
            self.wake.clear()
            while not self.out.empty():
                await self.ws.send_str(self.out.get_nowait())
            if self.latest is not None:
                frame, self.latest = self.latest, None
                await self.ws.send_bytes(frame)


class Room:
    def __init__(self, size, limits, quick):
        self.size, self.limits, self.quick = size, limits, quick
        while True:
            self.code = ''.join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(6))
            if self.code not in rooms:
                break
        rooms[self.code] = self
        self.players = []
        self.task = self.proc = None
        self.running = False

    def counts(self):
        return [sum(p.team == team for p in self.players) for team in (0, 1)]

    def publish(self):
        for p in self.players:
            p.send(json.dumps(dict(type="waiting", size=self.size, limits=self.limits,
                count=len(self.players), teams=self.counts(), team=p.team,
                roster=[[q.identity.name for q in self.players if q.team == t] for t in (0, 1)],
                code=None if self.quick else self.code)))

    def add(self, p):
        counts = self.counts()
        p.team = secrets.choice([0, 1]) if counts[0] == counts[1] else counts.index(min(counts))
        p.room = self
        self.players.append(p)
        self.publish()
        if len(self.players) == 2*self.size:
            self.task = asyncio.create_task(self.simulate())

    def stop(self, reason):
        rooms.pop(self.code, None)
        if self.task and self.task != asyncio.current_task():
            self.task.cancel()
        for p in self.players:
            p.room = None
            p.send(json.dumps(dict(type="error", message=reason)))
        self.players.clear()

    async def input(self, message):
        self.proc.stdin.write((json.dumps(message)+'\n').encode())
        await self.proc.stdin.drain()

    async def simulate(self):
        try:
            self.proc = await asyncio.create_subprocess_exec('node', str(ROOT/'simulation.cjs'),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
            await self.input(dict(size=self.size, limits=self.limits))
            ready = json.loads(await asyncio.wait_for(self.proc.stdout.readline(), 20))
            if not ready.get('ready'):
                raise RuntimeError('Simulation startup failed')
            players = sorted(self.players, key=lambda p:p.team)
            for slot, p in enumerate(players):
                p.slot = slot
                p.send(json.dumps(dict(type="start", size=self.size, light="day", slot=slot,
                    names=[q.identity.name for q in players], endsAt=ready['endsAt'], limits=self.limits)))
            deadline = time.monotonic()+30
            while not all(p.ready for p in players):
                if time.monotonic()>deadline:
                    raise RuntimeError('Player startup timed out')
                await asyncio.sleep(.025)
            await self.input(dict(begin=True))
            self.running = True
            while line := await self.proc.stdout.readline():
                msg = json.loads(line)
                p = players[msg['slot']]
                p.send(base64.b64decode(msg['bytes']) if 'bytes' in msg else msg['text'])
        except (RuntimeError, ValueError, OSError, asyncio.TimeoutError) as exc:
            print('Match interrupted:', exc, flush=True)
        finally:
            if self.proc and self.proc.returncode is None:
                self.proc.terminate()
                await self.proc.wait()
            if self.code in rooms:
                self.stop('A partida foi encerrada. Volte à busca ou crie outra sala.')


def admit(p, m):
    kind, size = m.get('type'), m.get('size')
    if kind == 'join':
        room = rooms.get(str(m.get('code','')).upper())
        if not room or room.quick or room.task:
            raise ValueError('Sala indisponível. Confira o código ou crie outra sala.')
    else:
        if kind not in ('quick','create') or type(size) != int or size not in (1,2):
            raise ValueError('Formato inválido.')
        room = next((r for r in rooms.values() if r.quick and kind=='quick' and r.size==size and not r.task),None)
        if not room:
            limits = DEFAULT if kind=='quick' else m.get('limits')
            if not isinstance(limits,dict) or any(type(limits.get(k))!=int or not 0<=limits[k]<=n
                    for k,n in [('goals',99),('minutes',120)]) or limits.get('goalType') not in ('small','large'):
                raise ValueError('Regras inválidas.')
            room = Room(size,limits,kind=='quick')
    room.add(p)


async def play(request):
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=2048)
    await ws.prepare(request)
    p = Player(ws)
    writer = asyncio.create_task(p.writer())
    try:
        first = await asyncio.wait_for(ws.receive_json(),15)
        if not isinstance(first,dict):
            raise ValueError('Pedido inválido.')
        ticket = first.get("ticket")
        identity = tickets.get(ticket) if isinstance(ticket, str) else None
        if identity is None:
            raise ValueError("Confirme seu apelido antes de entrar na sala.")
        # Allow a cancelled search to finish closing before admitting its replacement.
        if identity.game is not None:
            for _ in range(10):
                await asyncio.sleep(.025)
                if identity.game is None:
                    break
            if tickets.get(ticket) is not identity:
                raise ValueError("Confirme seu apelido antes de entrar na sala.")
            if identity.game is not None:
                raise ValueError("Você já está em uma busca ou partida aberta.")
        if identity.expiry:
            identity.expiry.cancel()
        identity.game = p
        p.identity = identity
        admit(p, first)
        async for msg in ws:
            if msg.type != WSMsgType.TEXT or not p.room:
                break
            m = json.loads(msg.data)
            if not isinstance(m,dict):
                break
            r, kind = p.room, m.get('type')
            if kind == 'ping':
                p.send(json.dumps(dict(type='pong',sent=m.get('sent'))))
            elif kind == 'team' and not r.quick and not r.task and r.size==2:
                team = m.get('team')
                if team in (0,1) and r.counts()[team]<2:
                    p.team=team
                r.publish()
            elif kind == 'started' and p.slot is not None:
                p.ready = True
            elif r.running and kind in ('move','action','syncInput','resync'):
                await r.input(dict(slot=p.slot,text=msg.data))
    except (ValueError,TypeError,asyncio.TimeoutError) as exc:
        await ws.send_json(dict(type='error',message=str(exc) or 'Conexão expirada.'))
    finally:
        if r := p.room:
            r.players.remove(p)
            if r.task or not r.players:
                r.stop('Um jogador saiu. A partida foi encerrada.')
            else:
                r.publish()
        if p.identity and p.identity.game is p:
            p.identity.game = None
            p.identity.disconnected()
        writer.cancel()
        await asyncio.gather(writer,return_exceptions=True)
    return ws


async def index(request):
    return web.FileResponse(ROOT/'index.html')


app = web.Application()
app.router.add_get('/',index)
app.router.add_get('/apelido',presence)
app.router.add_get('/jogar',play)
if __name__ == '__main__':
    web.run_app(app, port=int(os.environ.get('PORT',10000)))
