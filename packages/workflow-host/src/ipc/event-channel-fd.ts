/**
 * File descriptor the host's spawner wires the event-channel pipe onto.
 * The spawn convention gives the child stdin and stdout as the control
 * channel, stderr for diagnostics, and the event-channel write side at
 * fd 3. The child writes authenticated InferenceEvent frames there; the
 * supervisor reads the parent end as a `FrameReader`.
 *
 * This module imports nothing, so the workflow child can load it without
 * reaching the rest of the IPC layer.
 */
export const EVENT_CHANNEL_FD = 3;
