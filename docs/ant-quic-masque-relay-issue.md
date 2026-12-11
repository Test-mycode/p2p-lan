# MASQUE relay target handshake times out behind port-restricted NAT; `bind_port` is ignored and a fixed port is single-allocation

## Environment

- ant-quic: `0.37.2` and `0.38.0` (same behavior)
- Relay server: ant-quic `0.37.2`, public IPv4, MASQUE relay service enabled
- Client: NATed host, ant-quic endpoint
- Target: NATed host, ant-quic endpoint, also connected outbound to the relay
- Platform: Windows client, Linux relay, Linux target
- Relay usage: forced MASQUE relay, direct/HolePunch stages disabled

All addresses below are placeholders:

```text
R_PUBLIC:4010     public relay endpoint
R_PRIVATE         relay private/interface address
T_PUBLIC:4011     target's observed public UDP mapping
T_PRIVATE:4011    target private address
R_PUBLIC:49xxx    relay's per-session MASQUE data port
```

## Scenario

1. Target starts an ant-quic endpoint behind a typical home/port-restricted NAT.
2. Target connects outbound to the public relay:

   ```text
   target -> R_PUBLIC:4010
   ```

   The target's NAT creates a mapping:

   ```text
   T_PUBLIC:4011 <-> T_PRIVATE:4011
   ```

   and, because the mapping was created toward `R_PUBLIC:4010`, the target's NAT accepts replies only from that exact external endpoint (at least in this environment).

3. A different client also connects to the relay.
4. Client forces the relay stage:

   ```rust
   let mut strategy = StrategyConfig::default();
   strategy.ipv4_timeout = Duration::ZERO;
   strategy.ipv6_timeout = Duration::ZERO;
   strategy.holepunch_timeout = Duration::ZERO;
   strategy.max_holepunch_rounds = 0;
   strategy.coordinator = None;
   strategy.relay_enabled = true;
   strategy.relay_addrs = vec![R_PUBLIC:4010];

   client.connect_with_fallback_candidates(
       vec![T_PUBLIC:4011],
       Some(strategy),
       Some(target_peer_id),
   ).await;
   ```

5. The client receives a relay session and then times out:

   ```text
   Attempting MASQUE relay connection to T_PUBLIC:4011 via R_PUBLIC:4010
   Relay session established with public address: Some(R_PUBLIC:49xxx)
   MASQUE relay session established via R_PUBLIC:4010
   ...
   All connection strategies failed:
       DirectIPv4: No direct budget; Relay: Timeout
   ```

## What the packet capture shows

On the relay server, the relay session sends raw UDP to the target's public address:

```text
Out R_PRIVATE:49xxx > T_PUBLIC:4011 UDP length 1200
Out R_PRIVATE:49xxx > T_PUBLIC:4011 UDP length 1200
Out R_PRIVATE:49xxx > T_PUBLIC:4011 UDP length 1200
Out R_PRIVATE:49xxx > T_PUBLIC:4011 UDP length 1200
Out R_PRIVATE:49xxx > T_PUBLIC:4011 UDP length 1200
```

No reply is ever observed:

```text
(no T_PUBLIC:4011 > R_PRIVATE:49xxx packets)
```

At the same time, the normal relay-to-target connection is healthy:

```text
R_PRIVATE:4010 <-> T_PUBLIC:4011
```

Both directions have traffic and the target responds.

On the target host's `wlo1` interface, only packets from `R_PUBLIC:4010` are seen. No packets from `R_PUBLIC:49xxx` arrive. The target host firewall allows `1025-65535/udp`; the local filter input policy accepts those ports. Therefore the drop happens before the target host, in the target's upstream NAT.

## Current understanding

The relay session is established only between the client and the relay. The relay then creates a fresh per-session UDP socket and sends target-facing traffic from its own new source port (`R_PUBLIC:49xxx`).

For a target behind a port-restricted/symmetric NAT, the target's NAT only permits the exact external endpoint that the target originally connected to (`R_PUBLIC:4010`). It drops the relay's new source port (`R_PUBLIC:49xxx`), so the target never sees the client's QUIC Initial.

This means:

- `MASQUE relay session established` is not evidence that the target is reachable.
- The relay path cannot be established for this target because the target's NAT does not accept the relay data-plane source port.
- The relay data path does not use the relay's existing authenticated QUIC connection to the target; it forwards raw UDP from a new socket.

## Additional observation: `bind_port` appears to be ignored

`ConnectUdpRequest::bind_port(port)` exists and is encoded on the wire, but in `0.37.2` the relay server's `handle_connect_request` binds the session socket with port `0` regardless of the request. It appears that a client cannot request a specific relay data port.

We locally patched the server to honor `request.target_port` and confirmed that a fixed port allocation can be created. However, a fixed port alone does not solve the NAT problem unless the target has a mapping to that port, or unless the relay uses the target's existing connection.

## Related behavior with target-side allocation

We also tested a target-side relay allocation locally:

- target calls the internal `establish_relay_session(relay)` and receives a relay-assigned public address;
- target advertises that address;
- client dials the allocation address directly;
- connection succeeds, and the target accepts it.

This works because the client reaches the relay's allocation, and the relay forwards through the target's existing relay session.

But `P2pEndpoint` does not expose a public API for target-side allocation. `establish_relay_session` is on the internal `NatTraversalEndpoint`, and the only `P2pEndpoint` access is `inner_for_test` under `cfg(test)`. `0.38.0` appears to have the same API gap.

## Additional limitation: one fixed relay port appears to serve only one allocation

A separate deployment concern is multiple NATed targets behind one public relay, where the relay's security group/firewall exposes only a single UDP port.

In the fixed-port follow-up we patched `0.37.2` so that `ConnectUdpRequest::bind_port(port)` is honored and one target-side allocation can be created on, for example, `R_PUBLIC:4009`. That works for one target:

```text
target A allocation = R_PUBLIC:4009
client -> R_PUBLIC:4009 -> target A
```

However, the relay implementation creates a dedicated UDP socket per relay session/allocation. The fixed port is therefore effectively single-allocation: a second target asking for the same `R_PUBLIC:4009` cannot share it, and would need another port or a shared-socket demultiplexing design.

This is independent of the target-NAT problem above, but it blocks the common deployment shape:

```text
one relay, one opened UDP port, N NATed targets
```

With only one public port, we can make one target reachable; we cannot give each additional target its own allocation on the same port. A port range or a relay server that multiplexes all allocations over one socket would be required. We have not found a documented demultiplexing key or supported shared-port mode in the current API.

## Expected behavior

A caller using relay fallback should have a supported way to establish a relayed path for a target behind a port-restricted/symmetric NAT, without requiring a fixed public target port. Possible expected behaviors:

1. relay target traffic is forwarded over the target's existing authenticated QUIC connection; or
2. target-side allocation is publicly supported and advertiseable; or
3. the relay's target-facing source port can be coordinated with the target (relay punch / fixed relay port + target-initiated mapping); or
4. relay fallback clearly fails closed with a “target NAT not relayable” reason instead of only timing out.

## Questions

1. Is the current MASQUE relay design intentionally limited to targets whose public address accepts UDP from the relay's new per-session source port?
2. Is the relay target expected to have a full-cone/static mapping or a relay allocation of its own?
3. Is `ConnectUdpRequest::bind_port` intended to be honored by the relay server? If yes, is the current `0.37.2` behavior a bug?
4. Is there an intended public API for target-side relay allocation (or relay registration) on `P2pEndpoint`? If yes, what is the recommended flow?
5. Can a relay server reuse its already-established authenticated QUIC connection to the target instead of sending raw UDP from a new socket?
6. Is AQPM / relay punch intended to bootstrap the first relayed connection for a port-restricted target, or only upgrade an already-relayed connection to direct? The current API appears circular for this case.
7. What is the recommended way for an application to detect this condition and avoid repeatedly attempting a hot-loop relay that cannot work?
8. Is the relay designed to multiplex multiple allocations/sessions over one UDP port? If not, is a shared-socket mode planned, or must each allocation use a distinct port?
9. If a client requests a fixed `bind_port` that is already in use by another allocation, what should happen? We currently see no typed “port already allocated” error; should callers treat it as a terminal configuration error?
10. For a relay host with only one opened UDP port and multiple NATed targets, what is the supported deployment pattern: a port range, one relay per target, or a shared-socket relay server?

## Request

We would appreciate guidance on the intended architecture and whether this is a bug, a documented limitation, or an API gap. If the recommended path is target-side allocation, we are also interested in whether the maintainers would expose a public `P2pEndpoint` API for it.

## Notes

- Direct/HolePunch stages are disabled in this test to isolate the relay stage; this is not a normal production strategy.
- The relay endpoint and target connection remain healthy throughout; only the per-session data-plane source port is dropped by the target NAT.
- 0.38.0 was tested with the same topology and also timed out.
