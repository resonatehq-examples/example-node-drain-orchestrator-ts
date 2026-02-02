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

// Initialize Resonate client
const resonate = new Resonate({
  url: process.env.RESONATE_URL || "http://localhost:8001",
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

// In-memory tracking of operations
interface OperationState {
  operationId: string;
  status: "pending" | "in_progress" | "blocked" | "completed" | "failed";
  blockingPromiseId?: string;
  startedAt: string;
}

let currentOperation: OperationState | null = null;

/**
 * GET /health
 * Health check endpoint
 */
app.get("/health", (_req, res) => {
  res.json({ status: "ok", timestamp: new Date().toISOString() });
});

/**
 * GET /status
 * Get current drain operation status
 */
app.get("/status", async (_req, res) => {
  try {
    if (!currentOperation) {
      res.json({
        status: "idle",
        completedNodes: [],
        pendingNodes: [],
        results: [],
      } as StatusResponse);
      return;
    }

    // Query Resonate for promise state if we have a blocking promise
    let blockingPromiseId = currentOperation.blockingPromiseId;

    res.json({
      operationId: currentOperation.operationId,
      status: currentOperation.status,
      blockingPromiseId,
      startedAt: currentOperation.startedAt,
      completedNodes: [],
      pendingNodes: [],
      results: [],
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
    if (currentOperation && currentOperation.status === "in_progress") {
      res.status(409).json({
        error: "A drain operation is already in progress",
        operationId: currentOperation.operationId,
      });
      return;
    }

    const body = req.body as StartDrainRequest;
    const options: DrainOptions = {
      ...defaultOptions,
      ...body.options,
    };

    const operationId = `drain-${Date.now()}`;

    currentOperation = {
      operationId,
      status: "in_progress",
      startedAt: new Date().toISOString(),
    };

    console.log(`[Gateway] Starting drain operation: ${operationId}`);

    // Trigger the workflow via RPC (non-blocking)
    resonate
      .rpc(
        operationId,
        "drainAllNodes",
        operationId,
        options,
        body.nodeSelector,
        resonate.options({ target: "poll://any@default" })
      )
      .then((result) => {
        console.log(`[Gateway] Drain operation completed:`, result);
        if (currentOperation?.operationId === operationId) {
          currentOperation.status = "completed";
        }
      })
      .catch((error) => {
        console.error(`[Gateway] Drain operation failed:`, error);
        if (currentOperation?.operationId === operationId) {
          currentOperation.status = "failed";
        }
      });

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

    if (currentOperation) {
      currentOperation.status = "in_progress";
      currentOperation.blockingPromiseId = undefined;
    }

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
 * POST /skip/:nodeName
 * Convenience endpoint to skip a blocked node
 */
app.post("/skip/:nodeName", async (req, res) => {
  try {
    if (!currentOperation?.blockingPromiseId) {
      res.status(400).json({
        error: "No blocked operation to skip",
      });
      return;
    }

    const promiseId = currentOperation.blockingPromiseId;
    console.log(`[Gateway] Skipping node via promise ${promiseId}`);

    const data = Buffer.from(JSON.stringify("skip"), "utf8").toString("base64");
    await resonate.promises.resolve(promiseId, { data });

    currentOperation.status = "in_progress";
    currentOperation.blockingPromiseId = undefined;

    res.json({
      message: "Node skipped",
      nodeName: req.params.nodeName,
    });
  } catch (error) {
    const err = error as Error;
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /abort
 * Abort the current drain operation
 */
app.post("/abort", async (req, res) => {
  try {
    if (!currentOperation?.blockingPromiseId) {
      res.status(400).json({
        error: "No blocked operation to abort",
      });
      return;
    }

    const promiseId = currentOperation.blockingPromiseId;
    console.log(`[Gateway] Aborting operation via promise ${promiseId}`);

    const data = Buffer.from(JSON.stringify("abort"), "utf8").toString("base64");
    await resonate.promises.resolve(promiseId, { data });

    currentOperation.status = "failed";
    currentOperation.blockingPromiseId = undefined;

    res.json({
      message: "Operation aborted",
    });
  } catch (error) {
    const err = error as Error;
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /force
 * Force drain the blocked node
 */
app.post("/force", async (req, res) => {
  try {
    if (!currentOperation?.blockingPromiseId) {
      res.status(400).json({
        error: "No blocked operation to force",
      });
      return;
    }

    const promiseId = currentOperation.blockingPromiseId;
    console.log(`[Gateway] Force draining via promise ${promiseId}`);

    const data = Buffer.from(JSON.stringify("force"), "utf8").toString("base64");
    await resonate.promises.resolve(promiseId, { data });

    currentOperation.status = "in_progress";
    currentOperation.blockingPromiseId = undefined;

    res.json({
      message: "Force drain initiated",
    });
  } catch (error) {
    const err = error as Error;
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /retry
 * Retry draining the blocked node
 */
app.post("/retry", async (req, res) => {
  try {
    if (!currentOperation?.blockingPromiseId) {
      res.status(400).json({
        error: "No blocked operation to retry",
      });
      return;
    }

    const promiseId = currentOperation.blockingPromiseId;
    console.log(`[Gateway] Retrying drain via promise ${promiseId}`);

    const data = Buffer.from(JSON.stringify("retry"), "utf8").toString("base64");
    await resonate.promises.resolve(promiseId, { data });

    currentOperation.status = "in_progress";
    currentOperation.blockingPromiseId = undefined;

    res.json({
      message: "Retry initiated",
    });
  } catch (error) {
    const err = error as Error;
    res.status(500).json({ error: err.message });
  }
});

/**
 * DELETE /operation
 * Clear the current operation state (for testing)
 */
app.delete("/operation", (_req, res) => {
  currentOperation = null;
  res.json({ message: "Operation state cleared" });
});

// Start server
app.listen(PORT, () => {
  console.log("=".repeat(60));
  console.log("Node Drain Orchestrator - Gateway");
  console.log("=".repeat(60));
  console.log(`HTTP server listening on port ${PORT}`);
  console.log(`Resonate URL: ${process.env.RESONATE_URL || "http://localhost:8001"}`);
  console.log("\nEndpoints:");
  console.log("  GET  /health        - Health check");
  console.log("  GET  /status        - Get current operation status");
  console.log("  POST /drain         - Start drain operation");
  console.log("  POST /decision      - Make human decision (skip/retry/abort/force)");
  console.log("  POST /skip/:node    - Skip a blocked node");
  console.log("  POST /abort         - Abort current operation");
  console.log("  POST /force         - Force drain blocked node");
  console.log("  POST /retry         - Retry blocked node");
  console.log("=".repeat(60));
});
