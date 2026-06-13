import { describe, test, expect } from "bun:test";
import { getReadySteps } from "../backend/dag";
import type { WorkflowStep, StepStatus } from "../types/workflow";

describe("getReadySteps", () => {
  test("should return only pending steps that have all dependencies completed", () => {
    const steps: WorkflowStep[] = [
      { id: "A", command: "echo A" },
      { id: "B", command: "echo B", dependsOn: ["A"] },
      { id: "C", command: "echo C", dependsOn: ["B"] }
    ];
    const stepStatus: Record<string, StepStatus> = {
      A: "COMPLETED",
      B: "PENDING",
      C: "PENDING",
    };

    const ready = getReadySteps(steps, stepStatus);
    expect(ready).toEqual([{ id: "B", command: "echo B", dependsOn: ["A"] }]);
  });
});
