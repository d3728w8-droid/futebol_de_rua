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
# Apelidos ficam reservados por ticket, nunca por uma variável local do navegador.
nickname_by_ticket = {}
public_lobby_chat_connections = {}
public_lobby_chat_history = []  # Histórico temporário: permanece ao fechar o chat e zera ao reiniciar o servidor.
private_chat_connections = {}
nickname_by_key = {}
championship_players = {}  # Pontuação e ranking vivem apenas nesta temporada do processo.
NICKNAME_GRACE_SECONDS = 30

def online_player_count():
    # Conta identidades conectadas, não abas ou salas.
    return len({
        record.get("player_id")
        for record in nickname_by_ticket.values()
        if record.get("player_id")
        and record.get("ws") is not None
        and not record["ws"].closed
    })


async def publish_online_count():
    payload = {"type": "online_count", "count": online_player_count()}
    stale = []
    for record in list(nickname_by_ticket.values()):
        ws = record.get("ws")
        if ws is None or ws.closed:
            continue
        try:
            await ws.send_json(payload)
        except Exception:
            stale.append((record, ws))
    for record, ws in stale:
        if record.get("ws") is ws:
            record["ws"] = None
            record["disconnected_at"] = time.monotonic()




def award_championship_result(players, winner):
    player_ids = [p.player_id for p in players]
    if (len(set(player_ids)) != len(player_ids)
            or any(not player_id or player_id not in championship_players for player_id in player_ids)):
        print("Championship result skipped: missing or duplicate player ID.", flush=True)
        return False
    for player in players:
        profile = championship_players[player.player_id]
        profile["played"] = True
        if winner == 2:
            profile["points"] += 1
            profile["draws"] += 1
        elif player.team == winner:
            profile["points"] += 3
            profile["wins"] += 1
        else:
            profile["losses"] += 1
    return True
DEFAULT = dict(goals=0, minutes=5, goalType="small")


class Player:
    def __init__(self, ws):
        self.ws = ws
        self.room = None
        self.team = None
        self.slot = None
        self.out = asyncio.Queue(64)
        self.latest = None
        self.wake = asyncio.Event()
        self.ready = False
        self.nickname = ""
        self.nickname_ticket = ""
        self.player_id = ""
        self.start_message = None
        self.writer_task = None
        self.disconnected = False
        self.visual = {"appearance": {"skin": "#5b3a1e", "hs": 15, "hc": "#15100a"}, "uniform": {}}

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
    def __init__(self, size, limits, quick, mode="futsal"):
        self.size, self.limits, self.quick, self.mode = size, limits, quick, mode
        while True:
            self.code = ''.join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(6))
            if self.code not in rooms:
                break
        rooms[self.code] = self
        self.players = []
        self.task = self.proc = None
        self.running = False
        self.championship_scored = False
        self.forfeit_winner = None
        self.pending_moves = {}
        self.input_lock = asyncio.Lock()
        self.move_flush_task = None

    def counts(self):
        teams = 3 if self.size == 3 else 2
        return [sum(p.team == team for p in self.players) for team in range(teams)]

    def publish(self):
        roster = [[p.nickname for p in self.players if p.team == team] for team in range(3 if self.size == 3 else 2)]
        for p in self.players:
            p.send(json.dumps(dict(type="waiting", size=self.size, mode=self.mode, limits=self.limits,
                count=len(self.players), teams=self.counts(), team=p.team, roster=roster,
                code=None if self.quick else self.code)))

    def add(self, p):
        counts = self.counts()
        if self.size == 3:
            p.team = next(team for team in range(3) if all(player.team != team for player in self.players))
        else:
            p.team = secrets.choice([0, 1]) if counts[0] == counts[1] else counts.index(min(counts))
        p.room = self
        self.players.append(p)
        self.publish()
        capacity = 3 if self.size == 3 else 2*self.size
        if len(self.players) == capacity:
            self.task = asyncio.create_task(self.simulate())

    def stop(self, reason):
        rooms.pop(self.code, None)
        if self.task and self.task != asyncio.current_task():
            self.task.cancel()
        if self.move_flush_task and not self.move_flush_task.done():
            self.move_flush_task.cancel()
        self.pending_moves.clear()
        for p in self.players:
            p.room = None
            p.send(json.dumps(dict(type="error", message=reason)))
            # Libera o ticket imediatamente quando a sala termina. Sem isso,
            # uma nova busca pode chegar antes do fechamento do WebSocket antigo
            # e ser recusada como se o jogador ainda estivesse em outra partida.
            identity = nickname_by_ticket.get(p.nickname_ticket)
            if identity is not None and identity.get("game_ws") is p.ws:
                identity["game_ws"] = None
                async def close_stopped_socket(ws):
                    await asyncio.sleep(0.15)  # dá tempo de enviar o motivo do encerramento
                    if not ws.closed:
                        await ws.close()
                asyncio.create_task(close_stopped_socket(p.ws))
        self.players.clear()

    async def _write_input(self, message):
        self.proc.stdin.write((json.dumps(message)+'\n').encode())
        await self.proc.stdin.drain()

    async def _flush_moves(self):
        # Collapse bursts of obsolete movement packets to the newest state per
        # player. Discrete actions and full input syncs are never coalesced.
        await asyncio.sleep(1/60)
        try:
            async with self.input_lock:
                pending = list(self.pending_moves.values())
                self.pending_moves.clear()
                if pending and self.proc is not None and self.proc.stdin is not None:
                    for message in pending:
                        self.proc.stdin.write((json.dumps(message)+'\n').encode())
                    await self.proc.stdin.drain()
        except (BrokenPipeError, ConnectionResetError, OSError):
            return
        # A newer movement state may arrive while drain() yields to the event
        # loop. Make sure that state gets its own flush instead of being stranded.
        if self.pending_moves and (self.proc is not None and self.proc.stdin is not None):
            self.move_flush_task = asyncio.create_task(self._flush_moves())

    async def input(self, message):
        raw = message.get('text')
        if isinstance(raw, str):
            try:
                payload = json.loads(raw)
            except ValueError:
                payload = None
            if isinstance(payload, dict) and payload.get('type') == 'move' and isinstance(message.get('slot'), int):
                self.pending_moves[message['slot']] = message
                if self.move_flush_task is None or self.move_flush_task.done():
                    self.move_flush_task = asyncio.create_task(self._flush_moves())
                return

        async with self.input_lock:
            slot = message.get('slot')
            if isinstance(slot, int):
                pending = self.pending_moves.pop(slot, None)
                if pending is not None:
                    await self._write_input(pending)
            await self._write_input(message)

    async def simulate(self):
        try:
            self.proc = await asyncio.create_subprocess_exec('node', str(ROOT/'simulation.cjs'),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
            await self.input(dict(size=self.size, limits=self.limits, mode=self.mode))
            ready = json.loads(await asyncio.wait_for(self.proc.stdout.readline(), 20))
            if not ready.get('ready'):
                raise RuntimeError('Simulation startup failed')
            players = sorted(self.players, key=lambda p:p.team)
            names = [p.nickname for p in players]
            # Snapshot independente e ordenado: cada índice corresponde ao slot
            # do jogador em todas as conexões (0..1 no 1x1, 0..3 no 2x2).
            visuals = [clean_visual(p.visual) for p in players]
            for slot, p in enumerate(players):
                p.slot = slot
                p.start_message = json.dumps(dict(type="start", size=self.size, mode=self.mode, light="day", slot=slot,
                    names=names, visuals=visuals, endsAt=ready['endsAt'], limits=self.limits))
                p.send(p.start_message)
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
                if 'bytes' in msg:
                    packet = base64.b64decode(msg['bytes'])
                    # Snapshot autoritativo: magic nos bytes 0..3 e vencedor no byte 7.
                    if len(packet) >= 32 and packet[:4] == b'TRV3':
                        winner = int.from_bytes(packet[7:8], 'little', signed=True)
                        # A W.O. is authoritative: keep publishing the winning
                        # result even if the simulation continues producing snapshots.
                        if self.forfeit_winner in (0, 1):
                            packet = bytearray(packet)
                            packet[7] = self.forfeit_winner
                            packet = bytes(packet)
                            winner = self.forfeit_winner
                        if not self.championship_scored and winner in (0, 1, 2):
                            self.championship_scored = award_championship_result(players, winner)
                    p.send(packet)
                else:
                    p.send(msg['text'])
        except (RuntimeError, ValueError, OSError, asyncio.TimeoutError) as exc:
            print('Match interrupted:', exc, flush=True)
        finally:
            if self.proc and self.proc.returncode is None:
                self.proc.terminate()
                await self.proc.wait()
            if self.code in rooms:
                self.stop('A partida foi encerrada. Volte à busca ou crie outra sala.')


def normalize_nickname(value):
    if not isinstance(value, str):
        raise ValueError("Use de 1 a 7 letras.")
    name = unicodedata.normalize("NFC", value.strip())
    if not (1 <= len(name) <= 7) or not name.isalpha():
        raise ValueError("Use de 1 a 7 letras.")
    return name


def nickname_key(name):
    return unicodedata.normalize("NFC", name).casefold()


def prune_nicknames():
    now = time.monotonic()
    for ticket, record in list(nickname_by_ticket.items()):
        if record["ws"] is None and record["disconnected_at"] is not None and now - record["disconnected_at"] > NICKNAME_GRACE_SECONDS:
            nickname_by_ticket.pop(ticket, None)
            if nickname_by_key.get(record["key"]) is record:
                nickname_by_key.pop(record["key"], None)


async def claim_nickname(request):
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=1024)
    await ws.prepare(request)
    record = None
    try:
        message = await asyncio.wait_for(ws.receive_json(), 12)
        if not isinstance(message, dict):
            raise ValueError("Pedido de apelido inválido.")
        name = normalize_nickname(message.get("name"))
        player_id = message.get("playerId")
        if not isinstance(player_id, str) or len(player_id) != 9 or not player_id.isdigit():
            raise ValueError("O ID do jogador precisa ter exatamente 9 números. Recarregue o jogo.")
        key = nickname_key(name)
        prune_nicknames()
        ticket = message.get("ticket")
        record = nickname_by_ticket.get(ticket) if isinstance(ticket, str) else None
        if record and record["key"] != key:
            # O mesmo ticket pode trocar de nome, desde que o novo esteja livre.
            owner = nickname_by_key.get(key)
            if owner is not None and owner is not record:
                raise ValueError("Esse apelido já está em uso. Escolha outro.")
            if nickname_by_key.get(record["key"]) is record:
                nickname_by_key.pop(record["key"], None)
            record["key"] = key
            record["name"] = name
        else:
            owner = nickname_by_key.get(key)
            if owner is not None and owner is not record:
                raise ValueError("Esse apelido já está em uso. Escolha outro.")
            if record is None:
                ticket = secrets.token_urlsafe(32)
                record = {"ticket": ticket, "key": key, "name": name, "ws": None,
                          "disconnected_at": None, "game_ws": None}
                nickname_by_ticket[ticket] = record
            else:
                record["name"] = name
        # Uma reconexão com o mesmo ticket substitui a conexão antiga sem
        # permitir que o fechamento antigo libere a reserva nova.
        previous = record.get("ws")
        record["ws"] = ws
        record["disconnected_at"] = None
        nickname_by_key[key] = record
        if previous is not None and previous is not ws and not previous.closed:
            await previous.close()
        record["player_id"] = player_id
        visual = clean_visual(message.get("visual"))
        profile = championship_players.setdefault(player_id, {
            "id": player_id, "name": record["name"], "points": 0,
            "wins": 0, "losses": 0, "draws": 0, "played": False,
            "visual": visual, "created_at": time.time()
        })
        profile["name"] = record["name"]
        profile["visual"] = visual
        await ws.send_json({"name": record["name"], "ticket": record["ticket"], "playerId": player_id})
        await publish_online_count()
        async for msg in ws:
            if msg.type == WSMsgType.TEXT and msg.data.strip().lower() == "leave":
                if nickname_by_ticket.get(record["ticket"]) is record:
                    nickname_by_ticket.pop(record["ticket"], None)
                    if nickname_by_key.get(record["key"]) is record:
                        nickname_by_key.pop(record["key"], None)
                await publish_online_count()
                break
            if msg.type in (WSMsgType.ERROR, WSMsgType.CLOSE, WSMsgType.CLOSED):
                break
    except (ValueError, TypeError, asyncio.TimeoutError) as exc:
        if not ws.closed:
            await ws.send_json({"error": str(exc) or "Não foi possível reservar esse apelido."})
    finally:
        if record is not None and nickname_by_ticket.get(record["ticket"]) is record and record.get("ws") is ws:
            record["ws"] = None
            record["disconnected_at"] = time.monotonic()
            await publish_online_count()
    return ws


def clean_visual(value):
    if not isinstance(value, dict):
        value = {}
    appearance = value.get("appearance") if isinstance(value.get("appearance"), dict) else {}
    uniform = value.get("uniform") if isinstance(value.get("uniform"), dict) else {}
    valid_color = lambda color: isinstance(color, str) and len(color) == 7 and color.startswith("#") and all(c in "0123456789abcdefABCDEF" for c in color[1:])
    clean_uniform = {}
    # O editor salva nomes próprios; o avatar usa os campos canônicos abaixo.
    colors = {
        "c1": uniform.get("c1") or uniform.get("shirtA") or uniform.get("shirtColor"),
        "c2": uniform.get("c2") or uniform.get("shirtB") or uniform.get("shortsColor"),
        "c3": uniform.get("c3"),
        "boot": uniform.get("boot") or uniform.get("shoeColor"),
        "boot2": uniform.get("boot2") or uniform.get("shoeDetail"),
    }
    for key, color in colors.items():
        if valid_color(color):
            clean_uniform[key] = color
    pattern = uniform.get("p", uniform.get("shirtPattern"))
    if pattern in (0, 1, 2, 4):
        clean_uniform["p"] = pattern
    if valid_color(uniform.get("sockColor")):
        clean_uniform["sockColor"] = uniform["sockColor"]
    number = uniform.get("number")
    if type(number) is int and 0 <= number <= 99:
        clean_uniform["number"] = number
    for key in ("top", "bottom", "footwear"):
        item = uniform.get(key)
        if isinstance(item, str) and 1 <= len(item) <= 20 and all(c.islower() or c == "-" for c in item):
            clean_uniform[key] = item
    return {
        "appearance": {
            "skin": appearance.get("skin") if valid_color(appearance.get("skin")) else "#5b3a1e",
            "hs": appearance.get("hs") if appearance.get("hs") in (0, 2, 5, 8) else 15,
            "hc": appearance.get("hc") if valid_color(appearance.get("hc")) else "#15100a",
        },
        "uniform": clean_uniform,
    }


def admit(p, m):
    kind, size = m.get('type'), m.get('size')
    mode = m.get('mode', 'futsal') if kind == 'quick' else 'futsal'
    if kind == 'quick' and mode not in ('futsal', 'kingnet'):
        raise ValueError('Modalidade inválida.')
    if kind == 'join':
        room = rooms.get(str(m.get('code','')).upper())
        if not room or room.quick or room.task or len(room.players) >= (3 if room.size == 3 else 2*room.size):
            raise ValueError('Sala indisponível. Confira o código ou crie outra sala.')
    else:
        if kind not in ('quick','create') or type(size) != int or size not in ((1,2) if kind == 'quick' else (1,2,3)):
            raise ValueError('Formato inválido.')
        room = next((r for r in rooms.values() if r.quick and kind=='quick' and r.size==size and r.mode==mode and not r.task),None)
        if not room:
            limits = DEFAULT if kind=='quick' else m.get('limits')
            if kind == 'quick':
                limits = DEFAULT.copy()
            if not isinstance(limits,dict) or type(limits.get('minutes'))!=int or not 1<=limits['minutes']<=120 or limits.get('goalType') not in ('small','large'):
                raise ValueError('Defina um tempo de partida entre 1 e 120 minutos.')
            # O placar registra os gols, mas nenhuma sala usa meta de gols para encerrar.
            limits = dict(goals=0, minutes=limits['minutes'], goalType=limits['goalType'])
            room = Room(size,limits,kind=='quick',mode)
    room.add(p)


async def expire_disconnected_player(p, disconnected_ws):
    # Keep the authoritative slot reserved after a temporary network drop.
    # The simulation already neutralizes stale movement; reconnect can reuse
    # this same slot without interrupting the other players' match.
    await asyncio.sleep(12)
    if p.ws is not disconnected_ws:
        return
    room = p.room
    if room is not None and p in room.players and room.running:
        p.disconnected = True
        if room.size == 3:  # No modo livre, os outros jogadores continuam.
            return
        if room.championship_scored or room.forfeit_winner in (0, 1):
            return
        # 1x1: one disconnected player forfeits. 2x2: only a fully
        # disconnected team forfeits; one remaining teammate keeps playing.
        disconnected_by_team = [
            [player for player in room.players if player.team == team and player.disconnected]
            for team in (0, 1)
        ]
        required_per_team = room.size
        for team in (0, 1):
            if len(disconnected_by_team[team]) >= required_per_team:
                room.forfeit_winner = 1 - team
                print(f"Match W.O.: team {team} forfeited; team {1 - team} wins.", flush=True)
                break


async def play(request):
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=2048)
    await ws.prepare(request)
    p = Player(ws)
    writer = None
    try:
        first = await asyncio.wait_for(ws.receive_json(),15)
        if not isinstance(first,dict):
            raise ValueError('Pedido inválido.')
        prune_nicknames()
        ticket = first.get("ticket")
        identity = nickname_by_ticket.get(ticket) if isinstance(ticket, str) else None
        if identity is None or identity.get("ws") is None or identity["ws"].closed:
            raise ValueError("Confirme seu apelido antes de entrar na sala.")
        # Uma nova busca iniciada no lobby abandona qualquer vaga anterior
        # desse mesmo ticket, inclusive quando a queda de conexão ainda está na
        # janela de reconexão da partida antiga.
        if first.get("fresh") is True:
            for room in list(rooms.values()):
                for previous_player in room.players:
                    if previous_player.nickname_ticket == ticket:
                        previous_player.disconnected = True
            previous_game_ws = identity.get("game_ws")
            if previous_game_ws is not None and not previous_game_ws.closed:
                await previous_game_ws.close()
        elif identity.get("game_ws") is not None and not identity["game_ws"].closed:
            raise ValueError("Esse apelido já está conectado a uma partida.")
        p.nickname = identity["name"]
        p.nickname_ticket = ticket
        p.player_id = identity.get("player_id", "")
        p.visual = clean_visual(first.get("visual"))
        if p.player_id in championship_players:
            championship_players[p.player_id]["visual"] = p.visual
            championship_players[p.player_id]["name"] = p.nickname
        identity["game_ws"] = ws

        # Reattach the same player/slot if this ticket reconnects during a live match.
        resumed_room = next((room for room in rooms.values()
            if room.running and any(player.nickname_ticket == ticket and not player.disconnected
                                    for player in room.players)), None)
        resumed_player = next((player for player in resumed_room.players
            if player.nickname_ticket == ticket), None) if resumed_room else None
        # One permanent ID can occupy only one active online slot, even with different nicknames/tabs.
        duplicate_id = any(
            player.player_id == p.player_id and player.nickname_ticket != ticket
            and not player.disconnected
            for room in rooms.values() for player in room.players
        )
        if duplicate_id:
            raise ValueError("Este ID já está participando de outra partida online. Use apenas uma aba por jogador.")
        if resumed_player is not None:
            p = resumed_player
            p.disconnected = False
            if p.writer_task is not None:
                p.writer_task.cancel()
            p.ws = ws
            while not p.out.empty():
                p.out.get_nowait()
            p.send(json.dumps(dict(type="resume", size=resumed_room.size, slot=p.slot)))
            p.wake.set()  # Flush the most recent coalesced state after the resume packet.
        else:
            admit(p, first)
        writer = asyncio.create_task(p.writer())
        p.writer_task = writer
        async for msg in ws:
            if msg.type != WSMsgType.TEXT or not p.room:
                break
            m = json.loads(msg.data)
            if not isinstance(m,dict):
                break
            r, kind = p.room, m.get('type')
            if kind == 'leave':
                # Saída voluntária: libera o ID imediatamente para uma nova partida.
                # O slot antigo permanece neutro até a regra de desconexão decidir o W.O.
                p.disconnected = True
                break
            if kind == 'ping':
                p.send(json.dumps(dict(type='pong',sent=m.get('sent'))))
            elif kind == 'team' and not r.quick and not r.task and r.size==2:
                team = m.get('team')
                if team in (0,1) and r.counts()[team]<2:
                    p.team=team
                r.publish()
            elif kind == 'started' and p.slot is not None:
                p.ready = True
            elif kind == 'chat' and r.running:
                message = m.get('text')
                if isinstance(message, str):
                    message = " ".join(message.split())[:240]
                    if message:
                        payload = json.dumps(dict(type="game_chat", name=p.nickname, text=message))
                        for recipient in list(r.players):
                            if not recipient.disconnected and recipient.ws is not None and not recipient.ws.closed:
                                recipient.send(payload)
            elif r.running and kind in ('move','action','syncInput','resync'):
                await r.input(dict(slot=p.slot,text=msg.data))
    except (ValueError,TypeError,asyncio.TimeoutError) as exc:
        await ws.send_json(dict(type='error',message=str(exc) or 'Conexão expirada.'))
    finally:
        if p.nickname_ticket:
            identity = nickname_by_ticket.get(p.nickname_ticket)
            if identity is not None and identity.get("game_ws") is ws:
                identity["game_ws"] = None
        # A stale handler must never remove a player already rebound to a new socket.
        if p.ws is ws:
            if p.room is not None and p.room.running:
                asyncio.create_task(expire_disconnected_player(p, ws))
            elif p.room is not None:
                room = p.room
                if p in room.players:
                    room.players.remove(p)
                p.room = None
                if not room.players:
                    room.stop('Um jogador saiu da sala.')
                else:
                    room.publish()
        if writer is not None:
            writer.cancel()
            await asyncio.gather(writer,return_exceptions=True)
            if p.writer_task is writer:
                p.writer_task = None
    return ws


async def public_lobby_chat(request):
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=1024)
    await ws.prepare(request)
    identity = None
    try:
        first = await asyncio.wait_for(ws.receive_json(), 12)
        ticket = first.get("ticket") if isinstance(first, dict) else None
        identity = nickname_by_ticket.get(ticket) if isinstance(ticket, str) else None
        if identity is None or identity.get("ws") is None or identity["ws"].closed:
            await ws.send_json({"type": "error", "message": "Confirme seu apelido antes de entrar no chat."})
            return ws
        if identity.get("game_ws") is not None and not identity["game_ws"].closed:
            await ws.send_json({"type": "error", "message": "O chat público fica disponível apenas no lobby."})
            return ws
        public_lobby_chat_connections[ws] = identity
        await ws.send_json({"type": "ready"})
        for previous_message in public_lobby_chat_history:
            await ws.send_json({"type": "chat", **previous_message})
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                if msg.type in (WSMsgType.ERROR, WSMsgType.CLOSE, WSMsgType.CLOSED):
                    break
                continue
            try:
                data = json.loads(msg.data)
            except ValueError:
                continue
            if identity.get("ws") is None or identity["ws"].closed or (identity.get("game_ws") is not None and not identity["game_ws"].closed):
                await ws.send_json({"type": "error", "message": "O chat público fica disponível apenas no lobby."})
                break
            if not isinstance(data, dict) or data.get("type") != "chat":
                continue
            message = data.get("text")
            if not isinstance(message, str):
                continue
            message = " ".join(message.split())[:240]
            if not message:
                continue
            chat_message = {"name": identity["name"], "text": message}
            public_lobby_chat_history.append(chat_message)
            del public_lobby_chat_history[:-150]
            payload = json.dumps({"type": "chat", **chat_message})
            # Os clientes do chat usam conexões próprias; o conjunto é mantido abaixo.
            for chat_ws, chat_identity in list(public_lobby_chat_connections.items()):
                if chat_identity.get("ws") is not None and not chat_identity["ws"].closed:
                    active_game = chat_identity.get("game_ws")
                    if (active_game is None or active_game.closed) and not chat_ws.closed:
                        try:
                            await chat_ws.send_str(payload)
                        except Exception:
                            # Uma conexão quebrada não pode interromper o chat dos demais.
                            public_lobby_chat_connections.pop(chat_ws, None)
                            try:
                                await chat_ws.close()
                            except Exception:
                                pass
    except (asyncio.TimeoutError, TypeError):
        if not ws.closed:
            await ws.send_json({"type": "error", "message": "Não foi possível entrar no chat."})
    except Exception as exc:
        print(f"Public lobby chat connection error: {exc}", flush=True)
        if not ws.closed:
            try:
                await ws.close()
            except Exception:
                pass
    finally:
        public_lobby_chat_connections.pop(ws, None)
    return ws


async def private_lobby_chat(request):
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=2048)
    await ws.prepare(request)
    identity = None
    try:
        first = await asyncio.wait_for(ws.receive_json(), 12)
        ticket = first.get("ticket") if isinstance(first, dict) else None
        identity = nickname_by_ticket.get(ticket) if isinstance(ticket, str) else None
        if identity is None or identity.get("ws") is None or identity["ws"].closed:
            await ws.send_json({"type": "error", "message": "Confirme seu apelido para usar o chat particular."})
            return ws
        private_chat_connections[ws] = identity
        await ws.send_json({"type": "ready"})
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                if msg.type in (WSMsgType.ERROR, WSMsgType.CLOSE, WSMsgType.CLOSED):
                    break
                continue
            try:
                data = json.loads(msg.data)
            except ValueError:
                continue
            if not isinstance(data, dict):
                continue
            if identity.get("ws") is None or identity["ws"].closed:
                await ws.send_json({"type": "error", "message": "Sua conexão de apelido foi encerrada."})
                break
            action = data.get("type")
            target_id = data.get("playerId")
            if not isinstance(target_id, str) or len(target_id) != 9 or not target_id.isdigit():
                await ws.send_json({"type": "error", "message": "Informe um ID válido com 9 números."})
                continue
            if target_id == identity.get("player_id"):
                await ws.send_json({"type": "lookup_result", "found": False, "message": "Esse é o seu próprio ID."})
                continue
            target = next((record for record in nickname_by_ticket.values()
                if record.get("player_id") == target_id
                and record.get("ws") is not None and not record["ws"].closed), None)
            if action == "lookup":
                if target is None:
                    await ws.send_json({"type": "lookup_result", "found": False,
                        "message": "Não encontramos esse jogador online. Confira o ID."})
                else:
                    await ws.send_json({"type": "lookup_result", "found": True,
                        "playerId": target_id, "name": target.get("name", "Jogador")})
                continue
            if action != "send":
                continue
            if target is None:
                await ws.send_json({"type": "error", "message": "Esse jogador não está online no momento."})
                continue
            message = data.get("text")
            if not isinstance(message, str):
                continue
            message = " ".join(message.split())[:240]
            if not message:
                continue
            sender_payload = {"type": "private_sent", "from": identity.get("player_id"),
                "to": target_id, "name": identity.get("name", "Jogador"), "text": message}
            recipient_payload = {"type": "private_message", "from": identity.get("player_id"),
                "name": identity.get("name", "Jogador"), "text": message}
            await ws.send_json(sender_payload)
            for private_ws, private_identity in list(private_chat_connections.items()):
                if private_identity is target and not private_ws.closed:
                    try:
                        await private_ws.send_json(recipient_payload)
                    except (ConnectionError, RuntimeError):
                        pass
    except (asyncio.TimeoutError, TypeError):
        if not ws.closed:
            await ws.send_json({"type": "error", "message": "Não foi possível conectar ao chat particular."})
    finally:
        private_chat_connections.pop(ws, None)
    return ws


async def championship(request):
    player_id = request.query.get("id", "")
    eligible = [p for p in championship_players.values() if p.get("played")]
    eligible.sort(key=lambda p: p.get("name", "").casefold())
    eligible.sort(key=lambda p: (p.get("points", 0), p.get("wins", 0)), reverse=True)
    top10 = eligible[:10]
    me = championship_players.get(player_id)
    threshold = top10[9]["points"] if len(top10) == 10 else None
    needed = None if me is None or threshold is None else (0 if any(p["id"] == player_id for p in top10) else max(0, threshold - me.get("points", 0) + 1))
    def public_profile(p):
        return {"id": p["id"], "name": p["name"], "points": p["points"],
                "wins": p["wins"], "losses": p["losses"], "draws": p["draws"],
                "visual": p.get("visual", {})}
    return web.json_response({"top10": [public_profile(p) for p in top10],
        "me": public_profile(me) if me else None, "threshold": threshold,
        "needed": needed, "capacity": 10})


async def index(request):
    return web.FileResponse(ROOT/'index.html')


app = web.Application()
app.router.add_get('/',index)
app.router.add_get('/campeonato',championship)
app.router.add_get('/jogar',play)
app.router.add_get('/chat-publico',public_lobby_chat)
app.router.add_get('/chat-privado',private_lobby_chat)
app.router.add_get('/apelido',claim_nickname)
if __name__ == '__main__':
    web.run_app(app, port=int(os.environ.get('PORT',10000)))
