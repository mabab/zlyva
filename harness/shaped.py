"""A seeder with a chosen speed and round-trip time.

libtorrent's rate limiter releases data in half-second bursts and localhost has no latency, so
neither says anything about seeking on a real link. This one paces every block evenly and
starts answering a request one round trip after it arrives. A cancelled request that has not
been sent yet is dropped, as real clients do.
"""

import asyncio
import collections
import hashlib
import mmap
import os
import struct
import threading

import libtorrent as lt


# Message Stream Encryption, the receiving side. Real clients offer it, and some (anacrolix, so
# TorrServer too) never fall back to a plain handshake with a peer that hangs up on it.
MSE_PRIME = int(
    "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DD"
    "EF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563", 16)


def sha1(*parts):
    return hashlib.sha1(b"".join(parts)).digest()


class Rc4:
    def __init__(self, key):
        self.s = list(range(256))
        j = 0
        for i in range(256):
            j = (j + self.s[i] + key[i % len(key)]) & 255
            self.s[i], self.s[j] = self.s[j], self.s[i]
        self.i = self.j = 0
        self.apply(bytes(1024))

    def apply(self, data):
        s, i, j, out = self.s, self.i, self.j, bytearray(data)
        for n in range(len(out)):
            i = (i + 1) & 255
            j = (j + s[i]) & 255
            s[i], s[j] = s[j], s[i]
            out[n] ^= s[(s[i] + s[j]) & 255]
        self.i, self.j = i, j
        return bytes(out)


async def accept_handshake(reader, writer, info_hash, rtt):
    """The 68 byte BitTorrent handshake, however it was wrapped. Plaintext is chosen whenever the
    other side offers it, so payload costs the same for every client."""
    head = await reader.readexactly(20)
    if head == b"\x13BitTorrent protocol":
        return head + await reader.readexactly(48)
    their_public = head + await reader.readexactly(76)
    secret = int.from_bytes(os.urandom(20), "big")
    await asyncio.sleep(rtt)
    writer.write(pow(2, secret, MSE_PRIME).to_bytes(96, "big"))
    shared = pow(int.from_bytes(their_public, "big"), secret, MSE_PRIME).to_bytes(96, "big")
    seen = await reader.readexactly(20)
    for _ in range(512):
        if seen.endswith(sha1(b"req1", shared)):
            break
        seen += await reader.readexactly(1)
    else:
        raise ConnectionError("not an MSE handshake")
    wanted = bytes(a ^ b for a, b in zip(sha1(b"req2", info_hash), sha1(b"req3", shared)))
    if await reader.readexactly(20) != wanted:
        raise ConnectionError("unknown torrent")
    decrypt = Rc4(sha1(b"keyA", shared, info_hash))
    encrypt = Rc4(sha1(b"keyB", shared, info_hash))
    fixed = decrypt.apply(await reader.readexactly(14))
    provided, pad = struct.unpack(">IH", fixed[8:14])
    decrypt.apply(await reader.readexactly(pad))
    initial = struct.unpack(">H", decrypt.apply(await reader.readexactly(2)))[0]
    hello = decrypt.apply(await reader.readexactly(initial))
    if not provided & 1:
        raise ConnectionError("only encrypted streams offered")
    await asyncio.sleep(rtt)
    writer.write(encrypt.apply(bytes(8) + struct.pack(">IH", 1, 0)))
    return hello + await reader.readexactly(68 - len(hello))


class ShapedSeeder:
    def __init__(self, torrent, path, rate, rtt, host="127.0.0.1", corrupt=False, forgets=0):
        info = lt.torrent_info(lt.bdecode(torrent))
        self.info_hash = info.info_hashes().v1.to_bytes()
        self.piece_length = info.piece_length()
        self.pieces = info.num_pieces()
        self.rate, self.rtt, self.host = rate, rtt, host
        self.corrupt = corrupt
        self.forgets = forgets  # one request in so many is never answered, as some real peers do
        self.asked = 0
        self.file = open(path, "rb")
        self.data = mmap.mmap(self.file.fileno(), 0, access=mmap.ACCESS_READ)
        self.sent = 0
        self.writers = set()
        self.loop = asyncio.new_event_loop()
        ready = threading.Event()
        self.thread = threading.Thread(target=self._run, args=(ready,), daemon=True)
        self.thread.start()
        ready.wait()

    def _run(self, ready):
        asyncio.set_event_loop(self.loop)
        server = self.loop.run_until_complete(asyncio.start_server(self._peer, self.host, 0))
        self.port = server.sockets[0].getsockname()[1]
        ready.set()
        self.loop.run_forever()

    async def _peer(self, reader, writer):
        self.writers.add(writer)
        queue = collections.deque()
        wake = asyncio.Event()

        async def send():
            next_free = self.loop.time()
            while True:
                while not queue:
                    wake.clear()
                    await wake.wait()
                due = max(queue[0][0], next_free)
                delay = due - self.loop.time()
                if delay > 0.001:
                    await asyncio.sleep(delay)
                    continue  # it may have been cancelled meanwhile
                _, (index, begin, length) = queue.popleft()
                start = index * self.piece_length + begin
                block = self.data[start:start + length]
                if self.corrupt:
                    block = bytes([block[0] ^ 0xFF]) + block[1:]
                writer.write(struct.pack(">IBII", 9 + len(block), 7, index, begin) + block)
                self.sent += len(block)
                next_free = due + len(block) / self.rate
                await writer.drain()

        sender = None
        try:
            hello = await accept_handshake(reader, writer, self.info_hash, self.rtt)
            if hello[1:20] != b"BitTorrent protocol" or hello[28:48] != self.info_hash:
                return
            await asyncio.sleep(self.rtt)
            writer.write(hello[:20] + bytes(8) + self.info_hash + b"-SH0001-" + str(self.port).zfill(12).encode())
            bits = bytearray((self.pieces + 7) // 8)
            for i in range(self.pieces):
                bits[i // 8] |= 0x80 >> (i % 8)
            writer.write(struct.pack(">IB", 1 + len(bits), 5) + bytes(bits))
            writer.write(struct.pack(">IB", 1, 1))  # unchoke
            writer.transport.set_write_buffer_limits(high=64 * 1024)
            sender = asyncio.ensure_future(send())
            while True:
                length = struct.unpack(">I", await reader.readexactly(4))[0]
                if not length:
                    continue
                message = await reader.readexactly(length)
                if message[0] in (6, 8):
                    request = struct.unpack(">III", message[1:13])
                    if message[0] == 6:
                        self.asked += 1
                        if self.forgets and self.asked % self.forgets == 0:
                            continue
                        queue.append((self.loop.time() + self.rtt, request))
                        wake.set()
                    else:
                        for item in queue:
                            if item[1] == request:
                                queue.remove(item)
                                break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            if sender:
                sender.cancel()
            self.writers.discard(writer)
            writer.close()

    def hang_up(self):
        """Drops every connection but keeps listening, as peers do with an idle downloader."""
        self.loop.call_soon_threadsafe(lambda: [writer.close() for writer in list(self.writers)])

    def close(self):
        def stop():
            for writer in list(self.writers):
                writer.close()
            self.loop.stop()

        self.loop.call_soon_threadsafe(stop)
        self.thread.join(5)
        self.data.close()
        self.file.close()
