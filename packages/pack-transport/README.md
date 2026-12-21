# @intx/pack-transport

Git pack chunking and reassembly for the hub-sidecar wire. Splits
a packfile into ordered `repo.pack.push` frames on the sender, and
reassembles the chunks on the receiver while validating sequence
continuity and rejecting concurrent transfers for the same agent.

Consumed by `@intx/hub-sessions` and `@intx/hub-agent` to ship
workflow-run repository history across the WebSocket link.

```ts
import { chunkPack, createPackReceiver } from "@intx/pack-transport";

for (const chunk of chunkPack(packBytes)) {
  await ws.send({
    type: "repo.pack.push",
    agentAddress,
    generation,
    repoId,
    transferId,
    seq: chunk.seq,
    data: chunk.data,
  });
}

const receiver = createPackReceiver();
// On each inbound frame:
const reject = receiver.handlePush(frame);
if (reject) throw new Error(`pack transfer rejected: ${reject}`);
const completed = receiver.handleDone(doneFrame);
if (completed) {
  // completed.pack is the reassembled packfile bytes.
}
```

`createPackSender` owns the whole send side of the protocol. Its
`send(opts)` chunks the pack, emits the `repo.pack.push` frames and the
`repo.pack.done` frame through the `sendFrame` sink in
`PackSenderDeps`, and resolves when the matching `repo.pack.ack`
arrives. Route each inbound ack and reject frame to `handleAck` or
`handleReject`. A `repo.pack.reject` rejects the transfer with a
`PackRejectedError`, which carries the reason and the ref tip the
receiver holds. `cancelAll(reason)` rejects every transfer in flight,
for example when the connection closes. `@intx/hub-agent` uses the
sender for its workflow-run pack push.
