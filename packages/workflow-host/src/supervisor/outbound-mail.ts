import { getLogger } from "@intx/log";
import { validateAttachments } from "@intx/types/attachment-validation";
import { base64Decode, base64Encode } from "@intx/types/base64";
import type { OutboundMessage } from "@intx/types/mail-transport";
import { MAX_MAIL_OUTBOUND_BODY_BYTES } from "@intx/types/sidecar";

import type { ControlChannelSender } from "../ipc/control-sender";
import type {
  ControlPayload,
  OutboundMessagePayload,
} from "../ipc/control-payloads";

import type { WorkflowSupervisorBindings } from "./types";

// The supervisor's category, so log filters keyed on it keep matching.
const logger = getLogger(["workflow-host", "supervisor"]);

/**
 * The longest composed message, in base64 characters, that run code can post.
 * The margin leaves room for the JSON wrapper inside the hub's body cap.
 */
const MAX_COMPOSED_MAIL_BASE64_LENGTH = MAX_MAIL_OUTBOUND_BODY_BYTES - 1024;

/** The child a compose answers, which runs one compose at a time. */
type ComposingChild = {
  readonly controlSender: ControlChannelSender;
  composing: boolean;
};

/** The child's outbound mail: signed sends and composes, as the deployment. */
export function createOutboundMail(
  bindings: Pick<
    WorkflowSupervisorBindings,
    "mailBus" | "deploymentMailAddress"
  >,
) {
  /**
   * Send the child's outbound mail through the host transport, which signs
   * as the agent; the child never holds the signing key. A failure goes back
   * as `{ ok: false, reason }` so the mail tool fails loudly.
   *
   * The transport may hold keys for other deployments on this host, so any
   * sender but this deployment's address is refused before it signs.
   */
  async function sendOutboundMessage(
    controlSender: ControlChannelSender,
    data: Extract<ControlPayload, { type: "outbound.message" }>["data"],
  ): Promise<void> {
    try {
      if (data.senderAddress !== bindings.deploymentMailAddress) {
        logger.warn`outbound.message requestId=${data.requestId} named sender ${data.senderAddress}; refused, the child sends only as ${bindings.deploymentMailAddress}`;
        throw new Error(
          `the child sends mail only as ${bindings.deploymentMailAddress}, not ${data.senderAddress}`,
        );
      }
      const message = outboundMessageFromPayload(data.message);
      const receipt = await bindings.mailBus.sendOutbound(
        data.senderAddress,
        message,
      );
      await controlSender.send({
        type: "outbound.result",
        data: {
          requestId: data.requestId,
          result: {
            ok: true,
            messageId: receipt.messageId,
            status: receipt.status,
          },
        },
      });
    } catch (cause) {
      const reason = cause instanceof Error ? cause.message : String(cause);
      await controlSender.send({
        type: "outbound.result",
        data: {
          requestId: data.requestId,
          result: { ok: false, reason },
        },
      });
    }
  }

  /**
   * Sign a conversation message for the child without sending it, as the
   * deployment's address and with the hub's attachment checks. A message too
   * big for a REST mail request is refused here, not by the hub after signing.
   */
  async function composeMail(
    child: ComposingChild,
    data: Extract<ControlPayload, { type: "mail.compose.request" }>["data"],
  ): Promise<void> {
    const { controlSender } = child;
    if (child.composing) {
      await controlSender.send({
        type: "mail.compose.response",
        data: {
          requestId: data.requestId,
          result: {
            ok: false,
            reason: "another mail compose is in flight for this child",
          },
        },
      });
      return;
    }
    child.composing = true;
    try {
      const attachments = validateAttachments(
        (data.message.attachments ?? []).map((a) => ({
          mimeType: a.contentType,
          data: a.dataBase64,
          ...(a.name !== undefined ? { name: a.name } : {}),
        })),
      );
      if (!attachments.ok) {
        await controlSender.send({
          type: "mail.compose.response",
          data: {
            requestId: data.requestId,
            result: {
              ok: false,
              reason: attachments.error.message,
              attachmentError: attachments.error,
            },
          },
        });
        return;
      }
      const message: OutboundMessage = {
        to: data.message.to,
        type: "conversation.message",
        content: data.message.content,
      };
      if (attachments.attachments.length > 0) {
        message.attachments = attachments.attachments;
      }
      const composed = await bindings.mailBus.composeSigned(
        bindings.deploymentMailAddress,
        message,
      );
      const rawMessageBase64 = base64Encode(composed.rawBytes);
      if (rawMessageBase64.length > MAX_COMPOSED_MAIL_BASE64_LENGTH) {
        await controlSender.send({
          type: "mail.compose.response",
          data: {
            requestId: data.requestId,
            result: {
              ok: false,
              reason: `the composed message is ${String(rawMessageBase64.length)} characters of base64, over the ${String(MAX_COMPOSED_MAIL_BASE64_LENGTH)}-character limit of a mail request`,
            },
          },
        });
        return;
      }
      await controlSender.send({
        type: "mail.compose.response",
        data: {
          requestId: data.requestId,
          result: {
            ok: true,
            messageId: composed.messageId,
            rawMessageBase64,
          },
        },
      });
    } catch (cause) {
      const reason = cause instanceof Error ? cause.message : String(cause);
      await controlSender.send({
        type: "mail.compose.response",
        data: {
          requestId: data.requestId,
          result: { ok: false, reason },
        },
      });
    } finally {
      child.composing = false;
    }
  }

  return { sendOutboundMessage, composeMail };
}

/**
 * Rebuild an `OutboundMessage` from its wire form. Absent fields stay absent
 * for `exactOptionalPropertyTypes`.
 */
function outboundMessageFromPayload(
  payload: OutboundMessagePayload,
): OutboundMessage {
  const message: OutboundMessage = {
    to: payload.to,
    type: payload.type,
  };
  if (payload.cc !== undefined) message.cc = payload.cc;
  if (payload.subject !== undefined) message.subject = payload.subject;
  if (payload.content !== undefined) message.content = payload.content;
  if (payload.payload !== undefined) message.payload = payload.payload;
  if (payload.summary !== undefined) message.summary = payload.summary;
  if (payload.inReplyTo !== undefined) message.inReplyTo = payload.inReplyTo;
  if (payload.references !== undefined) message.references = payload.references;
  if (payload.correlationId !== undefined) {
    message.correlationId = payload.correlationId;
  }
  if (payload.sessionId !== undefined) message.sessionId = payload.sessionId;
  if (payload.tenantId !== undefined) message.tenantId = payload.tenantId;
  if (payload.attachments !== undefined) {
    message.attachments = payload.attachments.map((a) => ({
      name: a.name,
      contentType: a.contentType,
      data: base64Decode(a.dataBase64),
    }));
  }
  return message;
}
