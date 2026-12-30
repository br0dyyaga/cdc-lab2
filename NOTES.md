# Notes

Team: Alisher Alimgaliyev

**How to run my image:** `FULL-COMMIT-SHA` is the SHA of the last commit on `main`. The tests start it through `compose.yml`, which gives every copy its `NODE_ID` and `PEERS`:

```bash
IMAGE=ghcr.io/br0dyyaga/cdc-lab2:FULL-COMMIT-SHA docker compose up -d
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

**One bug I had, how I found it, and a link to the commit that fixed it:** I have no bug-fix commit to link: the
version I committed passed all tests. Instead I broke the code on purpose, locally, to see what the causal check does.
I replaced the condition in `can_show` with `return True`, so a node shows every message as soon as it arrives. Then
`./test.sh -k part3` failed with "node-c must hold the answer back: it has not seen the question", and the log of
node-c was `['answer']`. The network between node-a and node-c was cut, so the question could not reach node-c, but the
answer came through node-b. With the real check, node-c compares `seen = {"node-a": 1}` with its own log, finds 0
messages from node-a and keeps the answer in `waiting` until the question arrives. I restored the check afterwards.
