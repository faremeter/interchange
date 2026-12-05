import { type } from "arktype";

import {
  type DeliverSignalRequest,
  type DeployWorkflowRequest,
  type SendMessage,
  WorkflowDeploymentResponse,
  WorkflowRunEventsResponse,
  WorkflowRunListResponse,
  WorkflowRunTriggerResponse,
} from "@intx/types";

import type { Transport } from "./transport";

const WorkflowDeploymentList = WorkflowDeploymentResponse.array();

function workflowsBasePath(tenantId: string): string {
  return `/api/tenants/${tenantId}/workflows`;
}

export async function listWorkflowDeployments(
  transport: Transport,
  tenantId: string,
): Promise<WorkflowDeploymentResponse[]> {
  const raw = await transport.fetch<unknown>(
    "GET",
    `${workflowsBasePath(tenantId)}/deployments`,
  );
  const deployments = WorkflowDeploymentList(raw);
  if (deployments instanceof type.errors) {
    throw new Error(
      `Invalid workflow deployment list response: ${deployments.summary}`,
    );
  }
  return deployments;
}

export async function deployWorkflow(
  transport: Transport,
  tenantId: string,
  body: DeployWorkflowRequest,
): Promise<WorkflowDeploymentResponse> {
  const raw = await transport.fetch<unknown>(
    "POST",
    `${workflowsBasePath(tenantId)}/deployments`,
    body,
  );
  const deployment = WorkflowDeploymentResponse(raw);
  if (deployment instanceof type.errors) {
    throw new Error(`Invalid workflow deploy response: ${deployment.summary}`);
  }
  return deployment;
}

export async function deliverWorkflowSignal(
  transport: Transport,
  tenantId: string,
  runId: string,
  body: DeliverSignalRequest,
): Promise<void> {
  await transport.fetch(
    "POST",
    `${workflowsBasePath(tenantId)}/${runId}/signals`,
    body,
  );
}

export async function triggerWorkflowRun(
  transport: Transport,
  tenantId: string,
  runId: string,
  body: SendMessage,
): Promise<WorkflowRunTriggerResponse> {
  const raw = await transport.fetch<unknown>(
    "POST",
    `${workflowsBasePath(tenantId)}/${runId}/mail`,
    body,
  );
  const trigger = WorkflowRunTriggerResponse(raw);
  if (trigger instanceof type.errors) {
    throw new Error(
      `Invalid workflow run trigger response: ${trigger.summary}`,
    );
  }
  return trigger;
}

export async function listWorkflowRuns(
  transport: Transport,
  tenantId: string,
  runId: string,
): Promise<string[]> {
  const raw = await transport.fetch<unknown>(
    "GET",
    `${workflowsBasePath(tenantId)}/${runId}/runs`,
  );
  const list = WorkflowRunListResponse(raw);
  if (list instanceof type.errors) {
    throw new Error(`Invalid workflow run list response: ${list.summary}`);
  }
  return list.runIds;
}

export async function readWorkflowRunEvents(
  transport: Transport,
  tenantId: string,
  runId: string,
  eventRunId: string,
): Promise<WorkflowRunEventsResponse> {
  const raw = await transport.fetch<unknown>(
    "GET",
    `${workflowsBasePath(tenantId)}/${runId}/runs/${eventRunId}/events`,
  );
  const events = WorkflowRunEventsResponse(raw);
  if (events instanceof type.errors) {
    throw new Error(`Invalid workflow run events response: ${events.summary}`);
  }
  return events;
}
