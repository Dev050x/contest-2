import type {
  Workflow,
  StepState,
  WorkflowState,
  StepStatus,
} from "../types/workflow";
import { getWorkflow, setWorkflow } from "./workflow-store";
import { getReadySteps } from "./dag";
import { stepQueue } from "../queue/step-queue";
import { resultQueue } from "../queue/result-queue";
import { podManager } from "../pod-manager/pod-manager";

/**
 * TODO: Implement this class.
 *
 * The orchestrator is the brain of the system. It ties together
 * the DAG resolver, step queue, result queue, and pod manager.
 *
 * submitWorkflow(workflow):
 *   1. Store workflow in workflow-store with all steps as PENDING
 *   2. Run getReadySteps() to find immediately runnable steps
 *   3. Push each ready step into the step queue
 *   4. Mark those steps as QUEUED in workflow-store
 *
 * IMPORTANT: Store the workflow state before enqueueing the first ready step.
 * Result events can come back quickly, and the result handler must be able
 * to find the workflow in workflow-store.
 *
 * start():
 *   - Begin consuming from the result queue
 *   - Begin draining the step queue (send steps to pod manager)
 *   - For Section 1: sequential is fine
 *   - For Section 2: run parallel dispatch
 *
 * On StepResult received (from result queue consumer):
 *   1. Update the step's status in workflow-store
 *   2. If COMPLETED: run getReadySteps() again, enqueue newly unblocked steps
 *   3. Check if all steps done → update workflow status to "completed" or "failed"
 *
 * INVARIANT: Backend is the ONLY place that writes stepStatus.
 * Pod manager only pushes events. Orchestrator reads events and updates state.
 */
export class Orchestrator {
  async submitWorkflow(workflow: Workflow): Promise<void> {
    const stepState: Record<string, StepState> = {};
    const stepStatus: Record<string, StepStatus> = {};

    for (const step of workflow.steps) {
      stepState[step.id] = {
        stepId: step.id,
        status: "PENDING",
        podId: null,
      };
      stepStatus[step.id] = "PENDING";
    }

    setWorkflow(workflow.workflowId, {
      workflowId: workflow.workflowId,
      status: "pending",
      steps: workflow.steps,
      stepState: stepState,
    });

    const readySteps = getReadySteps(workflow.steps, stepStatus);
    for (const readyStep of readySteps) {
      await stepQueue.enqueue({
        stepId: readyStep.id,
        workflowId: workflow.workflowId,
        command: readyStep.command,
        enqueuedAt: Date.now(),
      });
    }

    for (const step of readySteps) {
      stepState[step.id] = {
        stepId: step.id,
        status: "QUEUED",
        podId: null,
      };
      stepStatus[step.id] = "QUEUED";
    }
  }

  async start(): Promise<void> {
    resultQueue.consume(async (result) => {
      const state = getWorkflow(result.workflowId);
      if (!state) return;

      const stepState = state.stepState[result.stepId];
      if (stepState) {
        stepState.status = result.status;
        stepState.podId = result.podId;
        stepState.stdout = result.stdout ?? stepState.stdout;
        stepState.exitCode = result.exitCode ?? stepState.exitCode;
        stepState.error = result.error ?? stepState.error;
      }

      const stepStatus: Record<string, StepStatus> = {};
      for (const [id, step] of Object.entries(state.stepState)) {
        stepStatus[id] = step.status;
      }

      if (result.status === "COMPLETED") {
        const readySteps = getReadySteps(state.steps, stepStatus);
        let enqueuedAt = Date.now();
        for (const readyStep of readySteps) {
          await stepQueue.enqueue({
            stepId: readyStep.id,
            workflowId: result.workflowId,
            command: readyStep.command,
            enqueuedAt: enqueuedAt++,
          });
          state.stepState[readyStep.id].status = "QUEUED";
        }
      }

      let allDone = true;
      let anyFailed = false;

      for (const step of state.steps) {
        const status = state.stepState[step.id].status;
        if (status === "FAILED") {
          anyFailed = true;
        } else if (status !== "COMPLETED" && status !== "SKIPPED") {
          allDone = false;
        }
      }

      if (allDone) {
        state.status = anyFailed ? "failed" : "completed";
      }

      setWorkflow(result.workflowId, state);
    });

    while (true) {
      const step = await stepQueue.dequeue();
      if (step) {
        podManager.dispatch(step).catch(console.error);
      } else {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    }
  }
}
export const orchestrator = new Orchestrator();
