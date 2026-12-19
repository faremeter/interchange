export {
  chooseFirstSidecarProvisioner,
  createSidecarPluginRegistry,
  formatProvisionerMismatches,
  type CreateSidecarPluginRegistryOpts,
  type SidecarPluginRegistry,
  type SidecarProvisionerAttempt,
  type SidecarProvisionerChoiceContext,
  type SidecarProvisionerChooser,
  type SidecarProvisionerSelection,
} from "./plugin-registry";
export {
  createDeploymentCapabilityPolicyResolver,
  createDeploymentForResolver,
  deploymentCapabilityPolicy,
  type DeploymentFor,
} from "./deployment-policy";
export {
  matchSidecarCapabilityPolicy,
  type EffectiveSidecarCapabilityPolicy,
  type SidecarCapabilityMatch,
  type SidecarCapabilityMismatch,
} from "./capability-policy";
export {
  DestroySidecarResult,
  EnsureSidecarResult,
  SidecarOperationFailure,
  type DestroySidecarRequest,
  type EnsureSidecarRequest,
  type SidecarCredentialIdentity,
  type SidecarCredentialResolver,
  type SidecarCredentials,
  type SidecarIdentityUse,
  type SidecarProvisioner,
  type ListSidecarsOptions,
  type SidecarProvisionerHost,
  type SidecarStoppedOptions,
  type SidecarStoppedResult,
} from "./contracts";
export {
  attachSidecarProvisioners,
  type AttachSidecarProvisionersDeps,
} from "./provisioner-host";
export {
  createRegisteredSidecarAuthorizer,
  createRegisteredSidecarProvisioner,
  createSidecarHostingCheck,
  createSidecarRegistrationService,
  sidecarRegistrationAction,
  syncRevokedSidecars,
  type RegisteredSidecarAuthorizer,
  type SidecarHostingCheck,
  type SidecarRegistrationService,
} from "./registered-sidecars";
export {
  createSidecarAllocationReconciler,
  type SidecarAllocationReconciler,
  type SidecarAllocationReconcilerDeps,
} from "./reconciler";

export type { SidecarReconciliationContext } from "./operation";
