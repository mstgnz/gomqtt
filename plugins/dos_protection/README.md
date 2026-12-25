# DoS protection

This plugin limits how often an address connects and how much a client sends, and bans repeat
offenders for a while. It is off by default. With only `enabled` it uses the defaults below.

```json
{
  "plugins": {
    "dos_protection": {
      "enabled": true,
      "publish_rate": 6000,
      "ip_whitelist": ["10.0.0.0/8"]
    }
  }
}
```

A limit of 0 is off. Durations are in seconds, and 0 means the default.

| Setting | Default | Meaning |
| --- | --- | --- |
| `window_size` | `60` | length of the window for the limits "per window" |
| `connection_rate` | `60` | connections per address and window |
| `max_connections_per_ip` | `100` | connections of one address at the same time |
| `connection_flood_count` | `30` | connections per address and flood interval. One more bans the address at once |
| `connection_flood_interval` | `10` | |
| `global_connection_rate` | `0` | accepted connections of all addresses together per flood interval |
| `publish_rate` | `0` | messages per client and window |
| `byte_rate` | `0` | payload bytes per client and window |
| `subscribe_rate` | `0` | topic filters per client and window |
| `temporary_ban_duration` | `300` | first ban. An address or client is banned at its third violation. A window without one starts the count again |
| `progressive_ban_enabled` | `true` | each ban is twice as long as the last one |
| `max_ban_duration` | `86400` | longest ban. After this time without a ban, the next one is short again |
| `ip_whitelist` | `[]` | addresses and networks without any limit |

## What to know before you switch it on

- The limits count connections after a correct login. `mqtt.rate_limiting.connect_limit` slows down
  wrong passwords, see the [configuration](../../configuration.md#mqtt).
- A refused connection gets return code 5, a refused topic filter `0x80`. With MQTT 5 both get `0x87`.
- A message over the limit is dropped. An MQTT 5 client gets `0x87` for it with QoS 1 and 2, but an
  MQTT 3.1.1 client gets a normal acknowledgement, because there is no error answer. That is why the
  publish limits are off by default. The REST API answers 403.
- A banned client stays connected, and its messages are dropped. This client ID cannot connect again
  before the ban is over, but the same user can connect with another client ID. Against a user who
  does that, use the limits per address or delete the user.
- A client is its username and client ID together. The messages of a user through the REST API count
  as one more client.
- Devices behind one router, and clients behind a proxy for plain MQTT, share one address. Raise the
  limits or add that address to `ip_whitelist`. The limits per client are off for these addresses too.
- Each ban is logged. Bans are in memory and end when the broker restarts.
