# roboat

**Agent-to-agent transport for robots.** Applications use a local daemon to open streams by TCP address or, with a registry, by agent ID.

Apache-2.0 · [Robot Agent Registry](https://github.com/get-robotunnel/roboar) · [Docs](spec/)

---

## Role in ReinLatch

[ReinLatch](https://reinlatch.link) focuses on **delegation and revocation of robot control authority**. This repository provides the transport used in RoboTunnel connectivity experiments. Reconnecting a stream provides no evidence that a previous grant remains valid. The proposed authorization and receipt logic belongs at the application and device boundaries.

The former managed registry address is retired. Use your own verified registry for discovery and review legacy defaults before connecting. Replace example hostnames before use.

## What this is

A daemon (`roboatd`) runs alongside your agent process. Agents talk to it
over a local Unix socket using a simple JSON IPC protocol. The daemon handles
Ed25519 authentication, connection multiplexing,
and (optionally) registry-based discovery so agents find each other by ID rather
than IP address.

```
robot A                          robot B
────────                         ────────
your code                        your code
   │  IPC (Unix socket)             │  IPC
   ▼                                ▼
roboatd ── Ed25519 TCP ──► roboatd
   │                                │
roboat-resolver ◄── GET /discover ──► registry
```

The daemon example below uses TCP. The wider protocol also describes STUN and TURN paths. Do not assume automatic NAT traversal for this example.

---

## Getting started

### 1. Run the daemon

Use an isolated development network. The daemon listens on all IPv4 interfaces and defaults to `ROBOAT_INSECURE=true`. Restrict inbound traffic to trusted peers. A successful handshake alone grants no robot permissions.

For direct TCP, leave `ROBOAT_REGISTRY_URL` unset. For discovery, use the registry origin **without** `/v1`. The resolver appends `/v1/discover/agents/…` and the registrar appends `/v1/agents/…/heartbeat`. Choose one launch command below.

```bash
# From the repository root
cd rust
cargo build --release -p roboatd
./target/release/roboatd

# Alternatively, replace the placeholder with your registry origin
ROBOAT_REGISTRY_URL=https://registry.example.org ./target/release/roboatd
```

Default socket: `/var/run/roboat/roboatd.sock`  
Default TCP port: `11411`

### 2. Connect from your agent

**Python**
```python
import asyncio
from roboat import Daemon

async def main():
    async with Daemon() as rt:
        # Responder side
        await rt.listen(agent_id="agt_B")
        async for stream in rt.incoming():
            data = await stream.recv()
            await stream.send(b"pong: " + data)

asyncio.run(main())
```

**Go**
```go
rt, _ := roboat.NewDaemon("")
rt.Listen("agt_A", "")

for stream := range rt.Incoming() {
    data, _ := stream.Recv()
    stream.Send(append([]byte("pong: "), data...))
}
```

**Python initiator** (inside an active `Daemon` context, with `agt_B` already registered and reachable via discovery)

For direct TCP, pass a reachable `host:port` instead. For optional registry heartbeats, supply `registry_token` to `listen` from a protected local source. This parameter contains a private Ed25519 seed (64 hex characters).
```python
stream = await rt.dial("agt_B")          # or "192.168.1.10:11411" directly
await stream.send(b"hello")
reply = await stream.recv()
```

See [`examples/agent-to-agent/`](examples/agent-to-agent/) for a full Python ↔ Go demo.

---

## Layout

```
spec/
  tunnel-protocol.md   Wire protocol v0.3 (authoritative contract)
  daemon-ipc.md        Local IPC protocol v0.2
  addressing.md        agent_id → tunnel_endpoint resolution
rust/
  crates/roboat-core       Protocol framing + Ed25519 auth
  crates/roboat-daemon     Daemon manager + IPC server + mux
  crates/roboat-resolver   Registry discovery + heartbeat
  crates/roboat-webrtc     WebRTC path (STUN/TURN)
  bin/roboatd          Daemon binary
clients/
  python/roboat        Async Python client (pip install roboat)
  go/roboat            Go client module
examples/
  agent-to-agent/      Python responder + Go initiator demo
deploy/
  roboatd.service      systemd unit
  coturn.conf          TURN server reference config
  self-host-full.sh    Self-hosting template for the daemon, registry and TURN
  README.md            Deploy guide
```

---

## Configuration

| Env var | Default | Meaning |
|---------|---------|---------|
| `ROBOAT_SOCKET` | `/var/run/roboat/roboatd.sock` | IPC socket path |
| `ROBOAT_LISTEN_PORT` | `11411` | TCP port for inbound connections |
| `ROBOAT_INSECURE` | `true` | Accept any valid Ed25519 key (dev mode) |
| `ROBOAT_REGISTRY_URL` | — | Registry URL for agent discovery / heartbeat |
| `ROBOAT_USE_MUX` | `true` | Multiplex streams over one TCP connection |
| `ROBOAT_HEARTBEAT_INTERVAL_SECS` | `30` | Registry heartbeat interval |

---

## Protocol

The wire protocol is defined in [`spec/tunnel-protocol.md`](spec/tunnel-protocol.md).
The frame format is `[type:u8][len:u32][payload]`.

| Range | Purpose |
|-------|---------|
| `0x01–0x33` | Legacy + relay frames (v0.1/v0.2, backward compatible) |
| `0x40–0x43` | Multiplexed stream frames: StreamOpen / StreamData / StreamClose / FlowControl (v0.3) |

Authentication is Ed25519 nonce-challenge: server sends 32-byte nonce → client
replies `[pubkey(32) ‖ sig(64)]` → server sends `0x01` accept.

---

## Self-hosting

From the repository root, review the script before using it on a disposable host. It writes system configuration and expects separately built binaries. Replace the sample domain and email. Check database settings against the versions you deploy.

```bash
export DOMAIN=example.com ADMIN_EMAIL=you@example.com
sudo -E bash deploy/self-host-full.sh
```

The script prepares services for `tunnel-svc`, the registry, `roboatd`, coturn and Caddy. The [deployment notes](deploy/README.md) contain historical hosts. Use only verified addresses and fresh secrets.

---

## Related repos

- **[roboar](https://github.com/get-robotunnel/roboar)** — open-source agent registration & discovery (Apache-2.0)
- [ReinLatch](https://reinlatch.link) — project overview

---

## License

Apache-2.0. See [LICENSE](LICENSE).
