# Workflow Streams subtree reads

`merge_stream` reads a root agent and the child streams that its dispatch events identify.
Brook trees use one shared Stream and do not need this merge.

A parent publishes `subagent_message_sent` before dispatching its Activity. The merge uses
`workflow_id` and `from_offset` to read the child's stream. The child publishes
`subagent_message_delivered` when it admits the message. Both events have the same `dispatch_id`.

Child turn events become visible after the matching delivery. The parent's
`subagent_reply_received` waits until the child's `turn_end` is visible. A rejected dispatch
has no accepted turn. Its reply releases the child reader without waiting for a delivery.

A message can join a child turn that is already active. The merge skips that turn's events
before delivery so it can reach the joined message. Registration events use turn zero and
remain visible without a delivery.

The merge preserves each stream's order. It does not use timestamps to order different streams.
The live selector prefers the first ready event. The replay selector prefers the first
mounted reader. Unrelated events can have different interleavings.

If a child cannot be read, the merge emits `subagent_stream_unavailable` and continues with
the parent. A stalled child gets a separate deadline only when it blocks a parent reply.
Progress from another child does not extend that deadline.

The resume cursor records the next root offset. Child events do not advance it. A reconnect
after a dispatch marker therefore omits that child's remaining detail. Reattach from the
beginning when every child event is needed. A root reply can still complete when its child
was not mounted by the resumed read.

Keep one `attach` stream open while submitting messages with `submit_message`. Restart it
when it ends and work remains. Replacing it on each send can discard child detail.
`send_message` expects a message that opens a separate turn. It rejects a joined turn with
`JoinedTurnError` while the admitted message continues running.
