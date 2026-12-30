# Notes

Team: Alisher Alimgaliyev

**How to run my image:** the tests start it through `compose.yml`, which gives every copy its `NODE_ID` and `PEERS`:

```bash
IMAGE=ghcr.io/YOUR-NAME/cdc-lab2:FULL-COMMIT-SHA docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'      # node-a
curl localhost:8002/log                                  # node-b shows "hi"
docker compose down
```

**One design decision and why:** all traffic between two nodes (chat, store versions, money, snapshot markers) goes
through one FIFO channel: one queue and one sender thread per peer. The thread repeats a message until the peer
answers 200 and only then takes the next one. Every message has a number, and the receiver ignores numbers it has
already processed, so a repeat after a lost answer is not applied twice. This gives "exactly once" for chat and money,
and the Chandy-Lamport snapshot needs exactly this order: money sent before a marker must arrive before the marker.
The price: while a peer is cut off, its queue grows in memory, and one slow message delays all later ones to that peer.

**One bug I had, how I found it, and a link to the commit that fixed it:** TODO
