/**
 * HTTP Gateway for Node Drain Orchestrator
 *
 * Provides REST API for:
 * - Starting drain operations
 * - Checking status
 * - Making human decisions (skip/retry/abort/force)
 */

import express from "express";
import { Resonate } from "@resonatehq/sdk";
import type {
  DrainOptions,
  StatusResponse,
  StartDrainRequest,
  HumanDecision,
  DEFAULT_DRAIN_OPTIONS,
} from "./types.js";

const app = express();
app.use(express.json());

const PORT = parseInt(process.env.GATEWAY_PORT || "3000");

// Initialize Resonate client.
//
// The gateway only *creates* and *resolves* promises (via rpc / promises.get /
// promises.resolve) — it never runs a registered function. It must therefore use
// a distinct group from the worker. If it shared the worker's default group, the
// server would round-robin workflow task dispatches to the gateway too, and the
// gateway would drop them with "Function 'drainAllNodes' is not registered",
// intermittently stalling the workflow.
const resonate = new Resonate({
  url: process.env.RESONATE_URL || "http://localhost:8001",
  group: "drain-gateway",
});

// Default drain options
const defaultOptions: DrainOptions = {
  evictionTimeout: 60000,
  drainTimeout: 300000,
  ignoreDaemonSets: true,
  deleteLocalData: true,
  force: false,
  gracePeriod: 30,
};

// Track active operation ID (query Resonate for actual state)
let currentOperationId: string | null = null;

/**
 * GET /health
 * Health check endpoint
 */
app.get("/health", (_req, res) => {
  res.json({ status: "ok", timestamp: new Date().toISOString() });
});

/**
 * GET /status or GET /status/:operationId
 * Get drain operation status by querying Resonate
 */
app.get("/status/:operationId?", async (req, res) => {
  const operationId = req.params.operationId || currentOperationId;
  try {
    if (!operationId) {
      res.json({
        status: "idle",
        message: "No active drain operation",
      } as StatusResponse);
      return;
    }

    // Query Resonate for the actual promise state
    const promise = await resonate.promises.get(operationId);

    if (!promise) {
      res.json({
        status: "idle",
        operationId: operationId,
        message: "Operation not found",
      } as StatusResponse);
      return;
    }

    // Map Resonate promise state to our status
    let status: "pending" | "in_progress" | "blocked" | "completed" | "failed";
    let result: any = null;

    const promiseState = (promise as any).state;
    const isCompleted = promiseState === "resolved" || promiseState === "rejected";

    if (isCompleted) {
      // Decode the result value (it's at promise.value.data)
      const base64Data = (promise as any).value?.data;
      if (base64Data) {
        try {
          const decoded = Buffer.from(base64Data, "base64").toString("utf8");
          result = JSON.parse(decoded);
          status = result.status || "completed";
        } catch (error) {
          console.error("[Gateway] Failed to decode result:", error);
          status = promiseState === "rejected" ? "failed" : "completed";
        }
      } else {
        status = promiseState === "rejected" ? "failed" : "completed";
      }
    } else {
      status = "in_progress";
    }

    // If still in progress, return minimal status
    if (!isCompleted) {
      res.json({
        operationId: operationId,
        status: "in_progress",
        startedAt: new Date((promise as any).createdOn || 0).toISOString(),
        message: "Workflow running. Check back when completed for detailed results.",
      });
      return;
    }

    // Completed - return full details
    res.json({
      operationId: operationId,
      status,
      startedAt: result?.startedAt || new Date((promise as any).createdOn || 0).toISOString(),
      completedAt: result?.completedAt || new Date((promise as any).completedOn || Date.now()).toISOString(),
      completedNodes: result?.nodes?.filter((n: any) => n.success).map((n: any) => n.node) || [],
      pendingNodes: result?.nodes?.filter((n: any) => !n.success).map((n: any) => n.node) || [],
      results: result?.nodes || [],
    } as StatusResponse);
  } catch (error) {
    const err = error as Error;
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /drain
 * Start a new drain operation
 */
app.post("/drain", async (req, res) => {
  try {
    // Check if there's an active operation by querying Resonate
    if (currentOperationId) {
      const existing = await resonate.promises.get(currentOperationId);
      const existingState = (existing as any)?.state;
      if (existing && existingState !== "resolved" && existingState !== "rejected") {
        res.status(409).json({
          error: "A drain operation is already in progress",
          operationId: currentOperationId,
        });
        return;
      }
    }

    const body = req.body as StartDrainRequest;
    const options: DrainOptions = {
      ...defaultOptions,
      ...body.options,
    };

    const operationId = `drain-${Date.now()}`;
    currentOperationId = operationId;

    console.log(`[Gateway] Starting drain operation: ${operationId}`);

    // Trigger the workflow via RPC (fire and forget - status lives in Resonate)
    resonate.rpc(
      operationId,
      "drainAllNodes",
      operationId,
      options,
      body.nodeSelector,
      resonate.options({ target: "poll://any@default" })
    );

    res.status(202).json({
      message: "Drain operation started",
      operationId,
      statusUrl: `/status`,
    });
  } catch (error) {
    const err = error as Error;
    console.error(`[Gateway] Error starting drain:`, err.message);
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /decision
 * Make a human decision for a blocked drain operation
 *
 * Body: { "decision": "skip" | "retry" | "abort" | "force", "promiseId": "..." }
 *
 * Note: Get the promiseId from the worker logs when it blocks
 */
app.post("/decision", async (req, res) => {
  try {
    const { decision, promiseId } = req.body as {
      decision: HumanDecision;
      promiseId: string;
    };

    if (!decision || !promiseId) {
      res.status(400).json({
        error: "Missing required fields: decision, promiseId",
        validDecisions: ["skip", "retry", "abort", "force"],
      });
      return;
    }

    if (!["skip", "retry", "abort", "force"].includes(decision)) {
      res.status(400).json({
        error: "Invalid decision",
        validDecisions: ["skip", "retry", "abort", "force"],
      });
      return;
    }

    console.log(`[Gateway] Resolving promise ${promiseId} with: ${decision}`);

    // Resolve the blocking promise
    const data = Buffer.from(JSON.stringify(decision), "utf8").toString(
      "base64"
    );
    await resonate.promises.resolve(promiseId, { data });

    res.json({
      message: "Decision recorded",
      decision,
      promiseId,
    });
  } catch (error) {
    const err = error as Error;
    console.error(`[Gateway] Error recording decision:`, err.message);
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /skip/:promiseId
 * Convenience endpoint to skip a blocked node
 */
app.post("/skip/:promiseId", async (req, res) => {
  try {
    const promiseId = req.params.promiseId;
    console.log(`[Gateway] Skipping node via promise ${promiseId}`);

    const data = Buffer.from(JSON.stringify("skip"), "utf8").toString("base64");
    await resonate.promises.resolve(promiseId, { data });

    res.json({
      message: "Node skipped",
      promiseId,
    });
  } catch (error) {
    const err = error as Error;
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /abort/:promiseId
 * Abort the current drain operation
 */
app.post("/abort/:promiseId", async (req, res) => {
  try {
    const promiseId = req.params.promiseId;
    console.log(`[Gateway] Aborting operation via promise ${promiseId}`);

    const data = Buffer.from(JSON.stringify("abort"), "utf8").toString("base64");
    await resonate.promises.resolve(promiseId, { data });

    res.json({
      message: "Operation aborted",
      promiseId,
    });
  } catch (error) {
    const err = error as Error;
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /force/:promiseId
 * Force drain the blocked node
 */
app.post("/force/:promiseId", async (req, res) => {
  try {
    const promiseId = req.params.promiseId;
    console.log(`[Gateway] Force draining via promise ${promiseId}`);

    const data = Buffer.from(JSON.stringify("force"), "utf8").toString("base64");
    await resonate.promises.resolve(promiseId, { data });

    res.json({
      message: "Force drain initiated",
      promiseId,
    });
  } catch (error) {
    const err = error as Error;
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /retry/:promiseId
 * Retry draining the blocked node
 */
app.post("/retry/:promiseId", async (req, res) => {
  try {
    const promiseId = req.params.promiseId;
    console.log(`[Gateway] Retrying drain via promise ${promiseId}`);

    const data = Buffer.from(JSON.stringify("retry"), "utf8").toString("base64");
    await resonate.promises.resolve(promiseId, { data });

    res.json({
      message: "Retry initiated",
      promiseId,
    });
  } catch (error) {
    const err = error as Error;
    res.status(500).json({ error: err.message });
  }
});

/**
 * DELETE /operation
 * Clear the current operation ID tracking (for testing)
 */
app.delete("/operation", (_req, res) => {
  currentOperationId = null;
  res.json({ message: "Operation ID cleared" });
});

// Start server
app.listen(PORT, () => {
  console.log("=".repeat(60));
  console.log("Node Drain Orchestrator - Gateway");
  console.log("=".repeat(60));
  console.log(`HTTP server listening on port ${PORT}`);
  console.log(`Resonate URL: ${process.env.RESONATE_URL || "http://localhost:8001"}`);
  console.log("\nEndpoints:");
  console.log("  GET  /health                - Health check");
  console.log("  GET  /status                - Get current operation status");
  console.log("  GET  /status/:operationId   - Get specific operation status");
  console.log("  POST /drain                 - Start drain operation");
  console.log("  POST /decision              - Make human decision (body: {decision, promiseId})");
  console.log("  POST /skip/:promiseId       - Skip a blocked node");
  console.log("  POST /abort/:promiseId      - Abort current operation");
  console.log("  POST /force/:promiseId      - Force drain blocked node");
  console.log("  POST /retry/:promiseId      - Retry blocked node");
  console.log("\nNote: Get promiseId from worker logs when workflow blocks");
  console.log("=".repeat(60));
});
