/**
 * Resonate Worker - Node Drain Orchestrator
 *
 * This worker implements durable workflows for draining Kubernetes nodes.
 * Features:
 * - Checkpointed progress (survives crashes)
 * - PDB-aware eviction
 * - Human-in-the-loop for blocked drains
 */

import { Resonate } from "@resonatehq/sdk";
import type { Context } from "@resonatehq/sdk";
import * as k8s from "./k8s.js";
import type {
  DrainOptions,
  NodeDrainResult,
  DrainOperationResult,
  PodInfo,
  HumanDecision,
  DEFAULT_DRAIN_OPTIONS,
} from "./types.js";

// Initialize Resonate with remote server
const resonate = new Resonate({
  url: process.env.RESONATE_URL || "http://localhost:8001",
});

// Store for tracking current operation (for gateway status queries)
let currentOperation: DrainOperationResult | null = null;

/**
 * Main drain workflow - orchestrates draining multiple nodes
 *
 * This is the top-level workflow that:
 * 1. Gets the list of worker nodes
 * 2. Drains each node sequentially (checkpointed)
 * 3. Handles blocked drains with human-in-the-loop
 */
function* drainAllNodes(
  ctx: Context,
  operationId: string,
  options: DrainOptions,
  nodeSelector?: Record<string, string>
): Generator<unknown, DrainOperationResult, unknown> {
  console.log(`\n[Drain] Starting drain operation: ${operationId}`);
  console.log(`[Drain] Options:`, JSON.stringify(options, null, 2));

  const startedAt = new Date().toISOString();
  const results: NodeDrainResult[] = [];

  // Step 1: Get nodes to drain (checkpointed)
  const nodes = yield* ctx.run(async () => {
    if (nodeSelector && Object.keys(nodeSelector).length > 0) {
      const selected = await k8s.getNodesBySelector(nodeSelector);
      return selected.filter((n) => !n.isControlPlane);
    }
    return await k8s.getWorkerNodes();
  });

  console.log(
    `[Drain] Found ${nodes.length} worker nodes to drain:`,
    nodes.map((n) => n.name)
  );

  if (nodes.length === 0) {
    return {
      operationId,
      status: "completed",
      startedAt,
      completedAt: new Date().toISOString(),
      nodes: [],
    };
  }

  // Update current operation status
  currentOperation = {
    operationId,
    status: "in_progress",
    startedAt,
    nodes: results,
    currentNode: nodes[0].name,
  };

  // Step 2: Drain each node (each drain is checkpointed)
  for (const node of nodes) {
    console.log(`\n[Drain] === Draining node: ${node.name} ===`);
    currentOperation.currentNode = node.name;

    // Drain single node (checkpointed operation)
    const result: NodeDrainResult = yield* ctx.run(
      drainSingleNode,
      node.name,
      options
    );
    results.push(result);

    // If drain failed and not in force mode, ask human what to do
    if (!result.success && !options.force) {
      console.log(`\n[Drain] Node ${node.name} drain blocked`);
      console.log(`[Drain] Waiting for human decision...`);

      // Create a blocking promise for human decision
      const decisionPromise = yield* ctx.promise<HumanDecision>({});
      currentOperation.status = "blocked";
      currentOperation.blockingPromiseId = decisionPromise.id;

      console.log(`[Drain] Promise ID for decision: ${decisionPromise.id}`);
      console.log(`[Drain] Resolve with: skip, retry, abort, or force`);

      // Wait for human to resolve the promise
      const decision: HumanDecision = yield* decisionPromise;
      console.log(`[Drain] Human decision: ${decision}`);

      currentOperation.status = "in_progress";
      currentOperation.blockingPromiseId = undefined;

      switch (decision) {
        case "abort":
          console.log(`[Drain] Aborting drain operation`);
          return {
            operationId,
            status: "failed",
            startedAt,
            completedAt: new Date().toISOString(),
            nodes: results,
          };

        case "retry":
          console.log(`[Drain] Retrying drain for node ${node.name}`);
          const retryResult: NodeDrainResult = yield* ctx.run(
            drainSingleNode,
            node.name,
            options
          );
          // Replace the failed result with retry result
          results[results.length - 1] = retryResult;
          break;

        case "force":
          console.log(`[Drain] Force draining node ${node.name}`);
          const forceResult: NodeDrainResult = yield* ctx.run(
            drainSingleNode,
            node.name,
            { ...options, force: true }
          );
          results[results.length - 1] = forceResult;
          break;

        case "skip":
          console.log(`[Drain] Skipping node ${node.name}`);
          break;
      }
    }

    // Update results in current operation
    currentOperation.nodes = [...results];
  }

  console.log(`\n[Drain] === Drain operation complete ===`);
  console.log(
    `[Drain] Results:`,
    results.map((r) => `${r.node}: ${r.success ? "OK" : "FAILED"}`)
  );

  const finalResult: DrainOperationResult = {
    operationId,
    status: results.every((r) => r.success) ? "completed" : "failed",
    startedAt,
    completedAt: new Date().toISOString(),
    nodes: results,
  };

  currentOperation = finalResult;
  return finalResult;
}

/**
 * Drain a single node - cordon, evict pods, wait for empty
 */
async function drainSingleNode(
  ctx: Context,
  nodeName: string,
  options: DrainOptions
): Promise<NodeDrainResult> {
  const startedAt = new Date().toISOString();
  let podsEvicted = 0;

  try {
    // Step 1: Cordon the node
    console.log(`[Drain] Cordoning node ${nodeName}`);
    await k8s.cordonNode(nodeName);

    // Step 2: Get pods on node
    console.log(`[Drain] Getting pods on node ${nodeName}`);
    const pods = await k8s.getPodsOnNode(nodeName, options.ignoreDaemonSets);
    console.log(`[Drain] Found ${pods.length} pods to evict`);

    // Step 3: Evict pods one by one
    for (const pod of pods) {
      // Skip completed/failed pods
      if (pod.phase === "Succeeded" || pod.phase === "Failed") {
        continue;
      }

      console.log(`[Drain] Evicting pod ${pod.namespace}/${pod.name}`);

      const evictResult = await k8s.evictPod(
        pod.name,
        pod.namespace,
        options.gracePeriod
      );

      if (!evictResult.success) {
        if (options.force) {
          // Force delete the pod
          console.log(`[Drain] Force deleting pod ${pod.namespace}/${pod.name}`);
          await k8s.deletePod(pod.name, pod.namespace, 0);
          podsEvicted++;
        } else {
          // Return blocked result
          return {
            node: nodeName,
            success: false,
            startedAt,
            podsEvicted,
            error: evictResult.error,
            blockedBy: pod,
          };
        }
      } else {
        podsEvicted++;
      }

      // Wait for pod to be deleted
      const deleted = await k8s.waitForPodDeletion(
        pod.name,
        pod.namespace,
        options.evictionTimeout
      );

      if (!deleted && !options.force) {
        return {
          node: nodeName,
          success: false,
          startedAt,
          podsEvicted,
          error: `Timeout waiting for pod ${pod.namespace}/${pod.name} to terminate`,
          blockedBy: pod,
        };
      }
    }

    // Step 4: Wait for node to be empty
    console.log(`[Drain] Waiting for node ${nodeName} to be empty`);
    const isEmpty = await k8s.waitForNodeEmpty(
      nodeName,
      options.ignoreDaemonSets,
      options.drainTimeout
    );

    if (!isEmpty && !options.force) {
      return {
        node: nodeName,
        success: false,
        startedAt,
        completedAt: new Date().toISOString(),
        podsEvicted,
        error: "Timeout waiting for node to be empty",
      };
    }

    console.log(`[Drain] Node ${nodeName} drained successfully`);

    return {
      node: nodeName,
      success: true,
      startedAt,
      completedAt: new Date().toISOString(),
      podsEvicted,
    };
  } catch (error) {
    const err = error as Error;
    console.error(`[Drain] Error draining node ${nodeName}:`, err.message);

    return {
      node: nodeName,
      success: false,
      startedAt,
      completedAt: new Date().toISOString(),
      podsEvicted,
      error: err.message,
    };
  }
}

// Register the workflow
resonate.register("drainAllNodes", drainAllNodes);

/**
 * Get the current operation status
 */
export function getCurrentOperation(): DrainOperationResult | null {
  return currentOperation;
}

/**
 * Start the worker
 */
async function main() {
  console.log("=".repeat(60));
  console.log("Node Drain Orchestrator - Worker");
  console.log("=".repeat(60));
  console.log(`Resonate URL: ${process.env.RESONATE_URL || "http://localhost:8001"}`);
  console.log("Waiting for drain operations...\n");

  // Keep the worker running
  process.on("SIGINT", () => {
    console.log("\n[Worker] Shutting down...");
    resonate.stop();
    process.exit(0);
  });

  process.on("SIGTERM", () => {
    console.log("\n[Worker] Shutting down...");
    resonate.stop();
    process.exit(0);
  });
}

main().catch(console.error);
