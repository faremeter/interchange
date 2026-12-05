export { authorize, evaluateGrants } from "./evaluate";
export type { AuthorizeOptions, ConditionMode, EvalOptions } from "./evaluate";
export { authorizeAction, authorizeActionUntil } from "./authorize-action";
export type {
  AuthorizeDecision,
  AuthorizeUntilDecision,
} from "./authorize-action";
export { matchPattern } from "./patterns";
export { patternSpecificity, grantSpecificity } from "./specificity";
export { evaluateMailAdmission } from "./mail-admission";
export type { MailAdmissionResult } from "./mail-admission";
export {
  evaluateMailSend,
  mailAddressDomain,
  mailSendResourceProblem,
} from "./mail-send";
export type {
  MailSendAuthorization,
  MailSendAuthorizer,
  MailSendDecision,
  MailSendResult,
  MailSendSender,
} from "./mail-send";
export { createConditionEvaluator } from "./condition-evaluator";
export { evaluateConditions, validateConditions } from "./conditions";
export {
  CREDENTIAL_USE_CONDITIONS_CHECK,
  RUN_CHILD_CONDITIONS_CHECK,
  validateGrantConditions,
} from "./grant-conditions";
export type {
  GrantConditionCheck,
  GrantConditionTarget,
} from "./grant-conditions";
export { HUB_CONDITION_REGISTRY } from "./hub-condition-registry";
export { RUN_CHILD_CONDITION_REGISTRY } from "./run-child-condition-registry";
export { MAIL_SEND_CONDITION_REGISTRY } from "./mail-send-condition-registry";
export { timeWindowEvaluator } from "./time-window";
export {
  actionConsumer,
  credentialBindingConsumer,
  toolConsumer,
  toolConsumerEvaluator,
  CREDENTIAL_USE_CONDITIONS,
} from "./tool-consumer";
export { createInMemoryGrantStore } from "./memory-store";
export type {
  AuthzResult,
  ConditionContext,
  ConditionEvaluator,
  ConditionRegistry,
  Effect,
  GrantRule,
  GrantStore,
  MatchedGrant,
} from "./types";
