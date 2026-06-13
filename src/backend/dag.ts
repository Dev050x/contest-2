import type { WorkflowStep, StepStatus } from "../types/workflow";

export function getReadySteps(
  steps: WorkflowStep[],
  stepStatus: Record<string, StepStatus>,
): WorkflowStep[] {
  const readySteps: WorkflowStep[] = [];
  for (const step of steps) {
    if (stepStatus[step.id] !== "PENDING") {
      continue;
    }

    if (!step.dependsOn) {
      readySteps.push(step);
    } else {
      const dependanceies = step.dependsOn;
      let isTrue = true;
      for (const dependancy of dependanceies) {
        if (stepStatus[dependancy] !== "COMPLETED") {
          isTrue = false;
          break;
        }
      }
      if (isTrue) {
        readySteps.push(step);
      }
    }
  }
  return readySteps;
}
