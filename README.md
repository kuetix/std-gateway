# std-gateway

Protocol adapters for a message broker: **STOMP 1.0/1.1/1.2** and **AMQP 1.0**, plus the pieces that make
them safe to run side by side. No engine dependency: plain Go, usable on its own.

An adapter owns only framing and session state. Every broker decision (login, ACLs, routing,
persistence, redelivery) happens behind the broker's REST API, which the adapter calls on loopback with
`Client`. That is ActiveMQ's TransportConnector / ProtocolConverter split.

| piece | what it is |
|---|---|
| `Client` | the REST client adapters speak (`Open`, `Send`, `Subscribe`, `Receive`, `Ack`, transactions...) |
| `Stamp(secret)` | HTTP middleware that fixes each connection's remote address, protocol and agent from the real socket. A client-supplied value is never trusted; only a loopback caller holding the per-process secret may name the peer behind it |
| `Registry` / `Default` | listeners that can be switched on and off at runtime (`Add`, `Set`, `List`, `CloseAll`); REST is registered fixed and cannot be turned off |
| `stomp.NewServer(client)` | STOMP server: transactions, durable subscriptions, ack modes |
| `amqp.NewServer(client)` | AMQP 1.0 server: SASL PLAIN, credit flow control, settlement modes, durable subscriptions, multi-frame transfers up to 8 MiB, own type codec (fuzzed) |

## Use from WSL

The gateway is a standard Kuetix package: a workflow declares which protocols the broker speaks, and the
admin workflows list and switch them.

```wsl
import gateway

state StartStomp {
  action gateway/listener.Start(config: {protocol: "stomp", address: ":61613", rest: "http://127.0.0.1:8161", stored: $saved.value}) as started
  on success -> Next
}
```

| transition | what it does |
|---|---|
| `listener.Announce(config)` | list a connector that cannot be switched off (`name`, `address`), such as the REST API |
| `listener.Start(config)` | `protocol` (`stomp`, `amqp`), `address` (empty or `off` skips it), `rest` (the broker's REST URL, called on loopback), `stored` (`"false"` registers it switched off). A busy port is `{enabled: false, error}`, not a failed step |
| `listener.List()` | every connector: address, on/off, open connections |
| `listener.Set(name, enabled)` | switch one on or off (off closes its connections); a refusal is `{ok: false, error}` |
| `listener.Stop()` | close everything |

`modules.Enable()` registers them; `modules.Shutdown()` closes the listeners. The persisted on/off choice is
the caller's: the broker stores it with `kahadb` and passes it back as `stored`.

**What stays Go, and why:** the frame codecs and per-connection session loops (STOMP, AMQP type codec,
credit and settlement). They are long-lived socket servers, not workflow steps, in the same way the HTTP server
under `std-http` is. Everything they *decide* (login, ACLs, routing, redelivery) is already WSL, reached through
the broker's REST API. One more piece remains plain Go in the application: the HTTP wrapper chain, three
lines that install `gateway.Stamp(gateway.Secret())` on the REST server.

The core packages (`gateway`, `gateway/stomp`, `gateway/amqp`) import no engine code; only
`modules/` does.

The server identifies itself as `kqm` in STOMP `CONNECTED` and the AMQP `open` properties.

Not supported: AMQP transactions, dynamic nodes, anonymous relay, link resume, selectors. OpenWire is not built.

```
go test ./...                                   # codec, framing and registry tests
KQM_BASE=http://127.0.0.1:8161 go test -race ./...   # + live tests against a running broker
```

## STOMP over WebSocket (`ws`) and MQTT (`mqtt`)

- **ws**, default `:61614`, path `/stomp` (the root works too): the STOMP sessions of the `stomp` adapter in WebSocket
  messages, subprotocols `v12.stomp`, `v11.stomp`, `v10.stomp`, for browsers (stomp.js). Any Origin is accepted; a client
  still has to log in in `CONNECT`.
- **mqtt**, default `:1883`: MQTT 3.1 and 3.1.1, as ActiveMQ's `mqtt://` transport. A user name and password are required.
  Topics are broker topics: `a/b/c` is `a.b.c`, `+` is `*`, `#` is `>`, so MQTT, STOMP, AMQP and REST meet on the same topic
  (a level may not contain `.`). QoS 0, 1 and 2 are accepted on publish; QoS 1 and 2 are stored persistent, QoS 0 is not.
  Delivery to a client is at most QoS 1 (a QoS 2 subscription is granted QoS 1). A session with clean-session off is a durable
  subscription named `<clientId>/<filter>`: it keeps collecting while the client is away. **Not supported:** retained messages and
  the will message (accepted, ignored), MQTT 5, queues.
- Both are switchable on the console's Protocols page like STOMP and AMQP.

## Static bridge (`bridge`)

Forwards a queue or topic of this broker to a destination on another broker: ActiveMQ's static network connector,
reduced to its core. It is an ordinary client of both brokers' REST APIs, so each side's login, ACLs and
persistence apply.

```json
[
  {"name": "orders-to-eu", "from": {"kind": "queue", "name": "orders"},
   "to": {"url": "http://eu-broker:8161", "user": "bridge", "passwordEnv": "EU_BRIDGE_PASSWORD", "name": "orders"}},
  {"name": "news-to-eu",   "from": {"kind": "topic", "name": "news.>"},
   "to": {"url": "http://eu-broker:8161", "user": "bridge", "passwordEnv": "EU_BRIDGE_PASSWORD", "name": "news.all"}}
]
```

Start the broker with `--bridges bridges.json` (or `KQM_BRIDGES`). Fields: `from` (local `kind` + `name`), `to` (`url`,
`user`, `password` or `passwordEnv`, optional `kind`/`name`, which default to the source), `localUser` and
`localPasswordEnv` (how the bridge logs in to this broker; default `admin` / `KQM_ADMIN_PASSWORD`), `maxHops` (3),
`batch` (10).

- **At least once.** The remote is written first, then the local message is acknowledged. A failure in between delivers
  the message twice; a failure before it delivers it later. Never zero times. Consumers should tolerate duplicates.
- **Outages.** Messages stay on the source while the remote is down. A topic is bridged through a durable subscription
  (`bridge-<name>`), so topic messages are kept too, from the moment the bridge has started once. The bridge retries with
  backoff (1 s to 30 s).
- **Loops.** Each hop adds `x-kqm-hops` (and `x-kqm-bridge`). A message that has crossed `maxHops` bridges is
  dead-lettered, not forwarded, so A to B to A cannot circulate forever.
- **Kept:** body, properties, persistence, priority, correlation id, reply-to. **Not kept:** expiry (TTL), ordering across
  a failure, transactions.
- A wildcard topic source needs an explicit `to.name`. Queues take no wildcards.
- State and counters: `GET /api/admin/bridges` and the console's Protocols page.
- **Not** failover and not load balancing: one bridge is one forwarding loop. It does not make two brokers one
  cluster, and the destination does not know where its messages came from beyond `x-kqm-bridge`.
