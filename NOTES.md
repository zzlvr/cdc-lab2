# Notes

Team: Arsen Kairbekov, Ulpan Omirbekkyzy

**How to run my image:**

```bash
IMAGE=ghcr.io/zzlvr/cdc-lab2:<full commit SHA> docker compose up
```

This starts node-a, node-b and node-c on ports 8001, 8002 and 8003. Try it:

```bash
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

**One design decision and why:**

All traffic between nodes (chat, store, money, snapshot markers) goes through one queue per peer. A background
thread sends the queue in order, and a packet leaves it only after the peer has confirmed it. Every packet has a
sequence number, so the receiver ignores a packet that arrives twice. This gives "exactly once, in order" in one
place, and no part needs its own retry code. The snapshot depends on it: Chandy-Lamport is correct only if a marker
cannot overtake money that was sent before it. The price: the queue is in memory, so a node that restarts loses it.

**One bug I had, how I found it, and a link to the commit that fixed it:**

TODO
