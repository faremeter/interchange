export {
  createHarness,
  defineMailTools,
  MAIL_FETCH_FAILED_FLAG,
  type Harness,
  type MailEnv,
  type MailToolWrapper,
} from "./harness";

export { createHarnessRuntimeCapabilities } from "./runtime-capabilities";
export type { HarnessRuntimeCapabilitiesOptions } from "./runtime-capabilities";

export {
  createCredentialProviderRegistry,
  createHttpCredentialProvider,
  builtinCredentialProviders,
} from "./credential-providers";
export type {
  CredentialProviderRegistry,
  FetchLike,
  HttpCredentialProviderOptions,
} from "./credential-providers";

export {
  createCredentialCapability,
  reconcileDeclaredCredentials,
} from "./credential-capability";
export type {
  CredentialCapabilityDeps,
  ResolvedCredentialBinding,
} from "./credential-capability";

export {
  buildConsumerCredentialCapability,
  buildCredentialCapabilities,
  createInferenceCredentialResolver,
} from "./step-credential-capabilities";
export type {
  CredentialMaterialCell,
  StepCredentialWiring,
} from "./step-credential-capabilities";

export { createActionCredentialsFactory } from "./action-credential-capability";
export type {
  ActionCredentialRequest,
  ActionCredentialWiring,
} from "./action-credential-capability";

export {
  createConnectorRouter,
  NoActiveConnectorThreadError,
  TurnAnswersNoMailError,
} from "./connector-router";
export type {
  ConnectorRouter,
  ConnectorReplyParts,
  ConnectorRouterOptions,
  RouteDecision,
} from "./connector-router";

export { driveConnectorReplies, sendConnectorReply } from "./reply-drain";
export type {
  AgentEventStream,
  ConnectorReplyDrain,
  ConnectorReplyDrainOpts,
  ConnectorReplySendOpts,
  ReplyFailurePhase,
  ReplySendFailure,
  ReplySettlement,
} from "./reply-drain";
