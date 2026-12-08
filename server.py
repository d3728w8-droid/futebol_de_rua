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
import hashlib
import hmac
import logging
import re
import sqlite3
from collections import deque
from contextlib import closing, contextmanager

DB_URL = os.environ.get("DATABASE_URL")
DB_PATH = os.environ.get("GAME_DATABASE_PATH", str(ROOT / "futebol.sqlite3"))
if DB_URL:
    import psycopg2
    DB_ERRORS = (sqlite3.Error, psycopg2.Error, OSError, RuntimeError)
else:
    DB_ERRORS = (sqlite3.Error, OSError, RuntimeError)


@contextmanager
def database(write=False):
    if DB_URL:
        connection = psycopg2.connect(DB_URL, connect_timeout=8)
    else:
        if os.getenv("RENDER") and not os.getenv("GAME_DATABASE_PATH"):
            raise RuntimeError("Configure DATABASE_URL no Render.")
        connection = sqlite3.connect(DB_PATH, timeout=10)
    with closing(connection), connection:
        cursor = connection.cursor()
        if not DB_URL:
            cursor.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        elif not write:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")

        def execute(statement, *args):
            cursor.execute(statement.replace("?", "%s") if DB_URL else statement, args)
            return cursor.fetchall() if cursor.description else []
        yield execute


def sql(statement, *args):
    with database(write=not statement.lstrip().upper().startswith("SELECT")) as execute:
        return execute(statement, *args)


def initialize():
    with database(write=True) as run:
        run("""CREATE TABLE IF NOT EXISTS accounts (
            id TEXT PRIMARY KEY, name TEXT NOT NULL, salt TEXT NOT NULL, pin_hash TEXT NOT NULL,
            session_hash TEXT NOT NULL, points INTEGER NOT NULL DEFAULT 0)""")
        run("CREATE TABLE IF NOT EXISTS seasons (id INTEGER PRIMARY KEY, champions TEXT)")
        run("INSERT INTO seasons(id) VALUES(1) ON CONFLICT DO NOTHING")
        run("""CREATE TABLE IF NOT EXISTS results (id TEXT PRIMARY KEY, season INTEGER NOT NULL,
            winner INTEGER NOT NULL, a TEXT, b TEXT, c TEXT, d TEXT)""")
        if not DB_URL:
            run("DROP TRIGGER IF EXISTS settle")
        run("""CREATE TABLE IF NOT EXISTS standings (
            player TEXT PRIMARY KEY REFERENCES accounts(id), reached BIGINT NOT NULL,
            listed INTEGER NOT NULL DEFAULT 0)""")
        run("""CREATE TABLE IF NOT EXISTS titles (
            season INTEGER REFERENCES seasons(id), player TEXT REFERENCES accounts(id),
            PRIMARY KEY(season, player))""")
        run("""CREATE TABLE IF NOT EXISTS ranking_clock (
            id INTEGER PRIMARY KEY, tick BIGINT NOT NULL)""")
        run("INSERT INTO ranking_clock VALUES(1,0) ON CONFLICT DO NOTHING")
        run("""INSERT INTO standings(player,reached) SELECT id,0 FROM accounts
            WHERE points>0 ON CONFLICT DO NOTHING""")
        for season, champions in run("""SELECT id,champions FROM seasons WHERE champions IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM titles WHERE titles.season=seasons.id)"""):
            for name in champions.split(" e "):
                run("INSERT INTO titles VALUES(?,?) ON CONFLICT DO NOTHING",season,name.casefold())


async def setup_db(app):
    await asyncio.to_thread(initialize)


RANK_ORDER = """FROM accounts a JOIN standings s ON s.player=a.id WHERE a.points>0
    ORDER BY a.points DESC,s.listed DESC,s.reached ASC,a.id ASC LIMIT 10"""


def profile(key):
    with database() as run:
        rows = run("""SELECT name,points,(SELECT MAX(id) FROM seasons),
            (SELECT champions FROM seasons WHERE champions IS NOT NULL ORDER BY id DESC LIMIT 1),
            (SELECT COUNT(*) FROM titles WHERE player=accounts.id) FROM accounts WHERE id=?""",key)
        if not rows:
            return None
        name, points, season, champions, titles = rows[0]
        return dict(name=name, points=points, season=season, champions=champions, titles=titles)


def leaderboard():
    with database() as run:
        season = run("SELECT MAX(id) FROM seasons")[0][0]
        rows = run("SELECT a.name,a.points "+RANK_ORDER)
        champions = run("""SELECT a.name FROM titles t JOIN accounts a ON a.id=t.player
            WHERE t.season=? ORDER BY a.id""",season-1)
        return dict(season=season, top=[dict(name=name,points=pts) for name,pts in rows],
                    champions=[row[0] for row in champions])


def record_result(match_id, season, winner, teams):
    slots = [team[i] if i<len(team) else None for team in teams for i in range(2)]
    with database(write=True) as run:
        # Serialize results before reading the season or assigning a tie-break sequence.
        tick = run("UPDATE ranking_clock SET tick=tick+1 WHERE id=1 RETURNING tick")[0][0]
        current = run("SELECT MAX(id) FROM seasons")[0][0]
        saved = run("""INSERT INTO results VALUES(?,?,?,?,?,?,?) ON CONFLICT(id)
            DO NOTHING RETURNING id""",match_id,season,winner,*slots)
        if not saved or current!=season or winner==2:
            return current
        for team_index, team in enumerate(teams):
            delta = 3 if team_index==winner else -3
            for player in team:
                changed = run("""UPDATE accounts SET points=CASE WHEN points+? < 0 THEN 0 ELSE points+? END
                    WHERE id=? AND (points>0 OR ?>0) RETURNING points""",delta,delta,player,delta)
                if changed:
                    run("""INSERT INTO standings(player,reached) VALUES(?,?)
                        ON CONFLICT(player) DO UPDATE SET reached=excluded.reached""",player,tick)
        champions = run("SELECT id,name FROM accounts WHERE points>=70 ORDER BY id")
        if champions:
            for key,_ in champions:
                run("INSERT INTO titles VALUES(?,?)",season,key)
            run("UPDATE seasons SET champions=? WHERE id=?"," e ".join(name for _,name in champions),season)
            run("INSERT INTO seasons(id) VALUES(?)",season+1)
            run("UPDATE accounts SET points=0 WHERE points>0")
            run("DELETE FROM standings")
            return season+1
        leaders = [row[0] for row in run("SELECT a.id "+RANK_ORDER)]
        run("UPDATE standings SET listed=0 WHERE listed=1")
        for key in leaders:
            run("UPDATE standings SET listed=1 WHERE player=?",key)
        return season


async def rankings_request(request):
    name = request.query.get("apelido")
    try:
        if name is None:
            result = await asyncio.to_thread(leaderboard)
        else:
            name = unicodedata.normalize("NFC",name.strip())
            if not (1<=len(name)<=7 and name.isalpha()):
                raise web.HTTPBadRequest()
            result = await asyncio.to_thread(profile,name.casefold())
            if result is None:
                raise web.HTTPNotFound()
        return web.json_response(result,headers={"Cache-Control":"no-store"})
    except DB_ERRORS:
        raise web.HTTPServiceUnavailable()

def token_hash(value):
    return hashlib.sha256(value.encode()).hexdigest()

def authenticate(name, data):
    key = name.casefold()
    row = sql("SELECT name,salt,pin_hash,session_hash FROM accounts WHERE id=?", key)
    session = data.get("session")
    if row and isinstance(session,str) and hmac.compare_digest(token_hash(session),row[0][3]):
        return row[0][0], session
    pin = data.get("pin")
    if not isinstance(pin,str) or not re.fullmatch(r"[0-9]{6}",pin):
        raise ValueError("Entre com seu apelido e PIN de 6 dígitos.")
    create = data.get("create") is True
    if create and row:
        raise ValueError("Apelido cadastrado. Use Entrar se a conta é sua.")
    if not create and not row:
        raise ValueError("Conta não encontrada. Use Criar conta no primeiro acesso.")
    salt = secrets.token_hex(16) if create else row[0][1]
    digest = hashlib.scrypt(pin.encode(),salt=bytes.fromhex(salt),n=16384,r=8,p=1).hex()
    session = secrets.token_urlsafe(32)
    if create:
        if not sql("""INSERT INTO accounts(id,name,salt,pin_hash,session_hash) VALUES(?,?,?,?,?)
            ON CONFLICT(id) DO NOTHING RETURNING id""",key,name,salt,digest,token_hash(session)):
            raise ValueError("Apelido já cadastrado.")
    else:
        if not hmac.compare_digest(digest,row[0][2]):
            raise ValueError("PIN incorreto.")
        sql("UPDATE accounts SET session_hash=? WHERE id=?",token_hash(session),key)
        name = row[0][0]
    return name, session

attempts = {}
auth_slots = asyncio.Semaphore(4)
def limit_attempts(key, address):
    now = time.monotonic()
    for label, limit in [(("name",key),8),(("ip",address),40)]:
        history = attempts.setdefault(label,deque())
        while history and history[0] <= now-60:
            history.popleft()
        if len(history)>=limit:
            raise ValueError("Aguarde um minuto antes de tentar novamente.")
        history.append(now)
    if len(attempts)>1000:
        for label in list(attempts):
            if not attempts[label] or attempts[label][-1]<=now-60:
                del attempts[label]

pending_results = set()
async def settle_match(match_id, season, winner, teams):
    participants = {key for team in teams for key in team}
    while True:
        try:
            current_season = await asyncio.to_thread(record_result,match_id,season,winner,teams)
            break
        except DB_ERRORS:
            logging.exception("Falha ao salvar resultado; tentando novamente")
            await asyncio.sleep(3)
    # Players in the lobby also need to see a season rollover.
    for record in list(names.values()):
        if record.socket is not None and not record.socket.closed:
            try:
                await record.socket.send_json(dict(rankingChanged=True, refresh=current_season!=season or record.key in participants))
            except ConnectionError:
                pass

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
        if not data.get("session") or data.get("pin"):
            limit_attempts(name.casefold(), request.remote)
        async with auth_slots:
            if names.get(name.casefold()) and names[name.casefold()].game and not data.get("session"):
                raise ValueError("Conta em partida. Encerre a partida antes de entrar em outro aparelho.")
            name, session = await asyncio.to_thread(authenticate,name,data)
            stats = await asyncio.to_thread(profile,name.casefold())
        previous_socket = None
        record = names.get(name.casefold())
        if record is not None:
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
            asyncio.create_task(previous_socket.close(code=4001))
        await ws.send_json(dict(name=record.name, ticket=record.ticket, session=session, profile=stats))
        async for msg in ws:
            if msg.type == WSMsgType.TEXT and msg.data == "profile":
                await ws.send_json(dict(profile=await asyncio.to_thread(profile,record.key)))
                continue
            if msg.type == WSMsgType.TEXT and msg.data == "leave":
                leaving = True
            break
    except (ValueError, TypeError, asyncio.TimeoutError) as exc:
        await ws.send_json(dict(error=str(exc) or "Tente novamente."))
    except DB_ERRORS:
        await ws.send_json(dict(error="Banco indisponível. Tente novamente em instantes."))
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
            season = (await asyncio.to_thread(sql,"SELECT MAX(id) FROM seasons"))[0][0] if self.quick else None
            match_id = secrets.token_hex(16)
            teams = [[p.identity.key for p in players if p.team==team] for team in (0,1)]
            await self.input(dict(begin=True))
            self.running = True
            while line := await self.proc.stdout.readline():
                msg = json.loads(line)
                p = players[msg['slot']]
                packet = base64.b64decode(msg['bytes']) if 'bytes' in msg else msg['text']
                # Authoritative TRV3 snapshot from this room's Node process.
                if season and isinstance(packet,bytes) and packet[:4]==b'TRV3' and packet[7] in (0,1,2):
                    task = asyncio.create_task(settle_match(match_id,season,packet[7],teams))
                    pending_results.add(task)
                    task.add_done_callback(pending_results.discard)
                    season = None
                p.send(packet)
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
app.on_startup.append(setup_db)
app.router.add_get('/',index)
app.router.add_get('/apelido',presence)
app.router.add_get('/jogar',play)
app.router.add_get('/classificacao',rankings_request)
if __name__ == '__main__':
    web.run_app(app, port=int(os.environ.get('PORT',10000)))
