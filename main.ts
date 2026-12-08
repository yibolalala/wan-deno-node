// VLESS over WebSocket server for Deno Deploy.
// The node UUID is read from the UUID environment variable.
const UUID_STR = (Deno.env.get("UUID") || "").trim().toLowerCase();
const uuidBytes = (() => {
  const hex = UUID_STR.replace(/-/g, "");
  const b = new Uint8Array(16);
  for (let i = 0; i < 16; i++) b[i] = parseInt(hex.substr(i * 2, 2), 16);
  return b;
})();

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a[i] ^ b[i];
  return diff === 0;
}

function base64UrlDecode(s: string): Uint8Array {
  const b64 = s.replace(/-/g, "+").replace(/_/g, "/");
  const padded = b64 + "=".repeat((4 - (b64.length % 4)) % 4);
  const bin = atob(padded);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

interface VlessHeader {
  version: number;
  command: number;
  port: number;
  host: string;
  headerLength: number;
}

// Returns null when more bytes are needed, throws on invalid data.
function parseVlessHeader(buf: Uint8Array): VlessHeader | null {
  if (buf.length < 18) return null;
  const version = buf[0];
  if (!bytesEqual(buf.subarray(1, 17), uuidBytes)) throw new Error("bad uuid");
  let idx = 17;
  const optLen = buf[idx];
  idx += 1 + optLen;
  if (buf.length < idx + 4) return null;
  const command = buf[idx++];
  const port = (buf[idx] << 8) | buf[idx + 1];
  idx += 2;
  const addrType = buf[idx++];
  let host = "";
  if (addrType === 1) {
    if (buf.length < idx + 4) return null;
    host = Array.from(buf.subarray(idx, idx + 4)).join(".");
    idx += 4;
  } else if (addrType === 2) {
    if (buf.length < idx + 1) return null;
    const len = buf[idx++];
    if (buf.length < idx + len) return null;
    host = new TextDecoder().decode(buf.subarray(idx, idx + len));
    idx += len;
  } else if (addrType === 3) {
    if (buf.length < idx + 16) return null;
    const parts: string[] = [];
    for (let i = 0; i < 8; i++) {
      parts.push(((buf[idx + i * 2] << 8) | buf[idx + i * 2 + 1]).toString(16));
    }
    host = parts.join(":");
    idx += 16;
  } else {
    throw new Error("bad address type");
  }
  return { version, command, port, host, headerLength: idx };
}

function concatBytes(chunks: Uint8Array[]): Uint8Array {
  let total = 0;
  for (const c of chunks) total += c.length;
  const out = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) {
    out.set(c, off);
    off += c.length;
  }
  return out;
}

Deno.serve((req: Request) => {
  const url = new URL(req.url);
  const upgrade = req.headers.get("upgrade") || "";

  if (upgrade.toLowerCase() !== "websocket") {
    if (url.pathname === "/" ) {
      return new Response("node is running", { status: 200 });
    }
    if (UUID_STR && url.pathname === `/${UUID_STR}`) {
      const host = url.host;
      const link =
        `vless://${UUID_STR}@${host}:443?encryption=none&security=tls&sni=${host}&type=ws&host=${host}&path=%2F#wan-deno-node`;
      return new Response(link, {
        status: 200,
        headers: { "content-type": "text/plain; charset=utf-8" },
      });
    }
    return new Response("not found", { status: 404 });
  }

  // Capture early-data header before upgrading: the request object is
  // closed once the WebSocket upgrade completes.
  const earlyDataHeader = req.headers.get("sec-websocket-protocol") || "";
  const { socket, response } = Deno.upgradeWebSocket(req);

  let tcp: Deno.TcpConn | null = null;
  let connecting = false;
  let connected = false;
  let closed = false;
  let pending: Uint8Array[] = [];
  let chunks: Uint8Array[] = [];
  let vlessVersion = 0;

  const closeAll = () => {
    if (closed) return;
    closed = true;
    try {
      tcp?.close();
    } catch { /* ignore */ }
    try {
      if (socket.readyState === WebSocket.OPEN) socket.close();
    } catch { /* ignore */ }
  };

  const startTcp = async (header: VlessHeader, firstPayload: Uint8Array) => {
    connecting = true;
    try {
      tcp = await Deno.connect({ hostname: header.host, port: header.port });
    } catch {
      closeAll();
      return;
    }
    connecting = false;
    connected = true;
    if (closed) {
      closeAll();
      return;
    }
    // Flush queued payload: first payload, then anything that arrived meanwhile.
    const queued = [firstPayload, ...pending];
    pending = [];
    for (const q of queued) {
      if (q.length === 0) continue;
      try {
        await tcp.write(q);
      } catch {
        closeAll();
        return;
      }
    }
    // Pump TCP -> WS, prepending the VLESS response header to the first chunk.
    (async () => {
      const reader = tcp!.readable.getReader();
      let first = true;
      try {
        while (!closed) {
          const { done, value } = await reader.read();
          if (done) break;
          if (!value || value.length === 0) continue;
          let out: Uint8Array;
          if (first) {
            out = new Uint8Array(value.length + 2);
            out[0] = vlessVersion;
            out[1] = 0;
            out.set(value, 2);
            first = false;
          } else {
            out = value;
          }
          if (socket.readyState === WebSocket.OPEN) {
            socket.send(out);
          } else {
            break;
          }
        }
      } catch { /* ignore */ }
      closeAll();
    })();
  };

  if (earlyDataHeader) {
    try {
      chunks.push(base64UrlDecode(earlyDataHeader));
    } catch { /* ignore */ }
  }

  socket.onmessage = (ev: MessageEvent) => {
    (async () => {
      let data: Uint8Array;
      if (ev.data instanceof ArrayBuffer) {
        data = new Uint8Array(ev.data);
      } else if (ev.data instanceof Blob) {
        data = new Uint8Array(await ev.data.arrayBuffer());
      } else {
        return;
      }
      if (connected && tcp) {
        try {
          await tcp.write(data);
        } catch {
          closeAll();
        }
        return;
      }
      if (connecting) {
        pending.push(data);
        return;
      }
      // Still collecting the VLESS header.
      chunks.push(data);
      const buf = concatBytes(chunks);
      let header: VlessHeader | null;
      try {
        header = parseVlessHeader(buf);
      } catch {
        closeAll();
        return;
      }
      if (!header) return; // need more bytes
      chunks = [];
      if (header.command !== 1) {
        // Only TCP is supported.
        closeAll();
        return;
      }
      vlessVersion = header.version;
      const firstPayload = buf.subarray(header.headerLength);
      startTcp(header, firstPayload);
    })();
  };

  socket.onclose = () => closeAll();
  socket.onerror = () => closeAll();

  return response;
});
