/**
 * Kubernetes client operations for node draining
 */

import * as k8s from "@kubernetes/client-node";
import type { NodeInfo, PodInfo } from "./types.js";

// Initialize the Kubernetes client
const kc = new k8s.KubeConfig();
kc.loadFromDefault();

const coreApi = kc.makeApiClient(k8s.CoreV1Api);

/**
 * Get all worker nodes (excluding control plane)
 */
export async function getWorkerNodes(): Promise<NodeInfo[]> {
  const response = await coreApi.listNode();
  
  console.log("[k8s] Response type:", typeof response);
  console.log("[k8s] Response keys:", Object.keys(response || {}));
  console.log("[k8s] Has .body?", !!response?.body);
  console.log("[k8s] Has .items?", !!response?.items);
  console.log("[k8s] Has .body.items?", !!(response as any)?.body?.items);
  
  // Try both .items and .body.items (API version difference)
  const items = response?.items || (response as any)?.body?.items;
  
  if (!items) {
    throw new Error("Failed to list nodes: API returned no items");
  }
  
  const nodes = items;

  return nodes
    .filter((node) => {
      // Exclude control plane nodes
      const labels = node.metadata?.labels || {};
      const isControlPlane =
        labels["node-role.kubernetes.io/control-plane"] !== undefined ||
        labels["node-role.kubernetes.io/master"] !== undefined;
      return !isControlPlane;
    })
    .map((node) => ({
      name: node.metadata?.name || "",
      isControlPlane: false,
      isSchedulable: node.spec?.unschedulable !== true,
      podCount: 0, // Will be populated separately if needed
      labels: node.metadata?.labels || {},
    }));
}

/**
 * Get all nodes matching a label selector
 */
export async function getNodesBySelector(
  selector: Record<string, string>
): Promise<NodeInfo[]> {
  const labelSelector = Object.entries(selector)
    .map(([k, v]) => `${k}=${v}`)
    .join(",");

  const response = await coreApi.listNode(
    undefined, // pretty
    undefined, // allowWatchBookmarks
    undefined, // _continue
    undefined, // fieldSelector
    labelSelector
  );

  const items = (response as any)?.body?.items || response?.items || [];
  
  return items.map((node: any) => {
    const labels = node.metadata?.labels || {};
    const isControlPlane =
      labels["node-role.kubernetes.io/control-plane"] !== undefined ||
      labels["node-role.kubernetes.io/master"] !== undefined;

    return {
      name: node.metadata?.name || "",
      isControlPlane,
      isSchedulable: node.spec?.unschedulable !== true,
      podCount: 0,
      labels: node.metadata?.labels || {},
    };
  });
}

/**
 * Cordon a node (mark as unschedulable)
 */
export async function cordonNode(nodeName: string): Promise<void> {
  console.log(`[K8s] Cordoning node: ${nodeName}`);

  await coreApi.patchNode(
    nodeName,
    {
      spec: {
        unschedulable: true,
      },
    },
    undefined, // pretty
    undefined, // dryRun
    undefined, // fieldManager
    undefined, // fieldValidation
    undefined, // force
    {
      headers: { "Content-Type": "application/strategic-merge-patch+json" },
    }
  );

  console.log(`[K8s] Node ${nodeName} cordoned`);
}

/**
 * Uncordon a node (mark as schedulable)
 */
export async function uncordonNode(nodeName: string): Promise<void> {
  console.log(`[K8s] Uncordoning node: ${nodeName}`);

  await coreApi.patchNode(
    nodeName,
    {
      spec: {
        unschedulable: false,
      },
    },
    undefined, // pretty
    undefined, // dryRun
    undefined, // fieldManager
    undefined, // fieldValidation
    undefined, // force
    {
      headers: { "Content-Type": "application/strategic-merge-patch+json" },
    }
  );

  console.log(`[K8s] Node ${nodeName} uncordoned`);
}

/**
 * Get all pods on a specific node
 */
export async function getPodsOnNode(
  nodeName: string,
  ignoreDaemonSets: boolean = true
): Promise<PodInfo[]> {
  const response = await coreApi.listPodForAllNamespaces(
    undefined, // allowWatchBookmarks
    undefined, // _continue
    `spec.nodeName=${nodeName}` // fieldSelector
  );

  const items = (response as any)?.body?.items || response?.items || [];
  const pods: PodInfo[] = [];

  for (const pod of items) {
    // Skip mirror pods (static pods managed by kubelet)
    if (pod.metadata?.annotations?.["kubernetes.io/config.mirror"]) {
      continue;
    }

    // Check if controlled by DaemonSet
    const ownerRefs = pod.metadata?.ownerReferences || [];
    const isControlledByDaemonSet = ownerRefs.some(
      (ref) => ref.kind === "DaemonSet"
    );

    // Skip DaemonSet pods if requested
    if (ignoreDaemonSets && isControlledByDaemonSet) {
      continue;
    }

    pods.push({
      name: pod.metadata?.name || "",
      namespace: pod.metadata?.namespace || "default",
      nodeName: pod.spec?.nodeName || "",
      phase: pod.status?.phase || "Unknown",
      isControlledByDaemonSet,
      hasPDB: false, // Will check separately
      terminationGracePeriod: pod.spec?.terminationGracePeriodSeconds || 30,
    });
  }

  return pods;
}

/**
 * Evict a pod using the Eviction API (respects PDBs)
 */
export async function evictPod(
  podName: string,
  namespace: string,
  gracePeriodSeconds: number = 30
): Promise<{ success: boolean; error?: string }> {
  console.log(`[K8s] Evicting pod: ${namespace}/${podName}`);

  try {
    const eviction: k8s.V1Eviction = {
      apiVersion: "policy/v1",
      kind: "Eviction",
      metadata: {
        name: podName,
        namespace: namespace,
      },
      deleteOptions: {
        gracePeriodSeconds,
      },
    };

    await coreApi.createNamespacedPodEviction(podName, namespace, eviction);

    console.log(`[K8s] Pod ${namespace}/${podName} evicted`);
    return { success: true };
  } catch (error: unknown) {
    const err = error as { response?: { statusCode?: number }; message?: string };

    // 429 = Too Many Requests (PDB violation)
    if (err.response?.statusCode === 429) {
      console.log(
        `[K8s] Pod ${namespace}/${podName} eviction blocked by PDB`
      );
      return {
        success: false,
        error: "Blocked by PodDisruptionBudget",
      };
    }

    // 404 = Pod already gone
    if (err.response?.statusCode === 404) {
      console.log(`[K8s] Pod ${namespace}/${podName} already deleted`);
      return { success: true };
    }

    console.error(`[K8s] Failed to evict pod ${namespace}/${podName}:`, err.message);
    return {
      success: false,
      error: err.message || "Unknown error",
    };
  }
}

/**
 * Wait for a pod to be deleted
 */
export async function waitForPodDeletion(
  podName: string,
  namespace: string,
  timeoutMs: number = 60000
): Promise<boolean> {
  const startTime = Date.now();

  while (Date.now() - startTime < timeoutMs) {
    try {
      await coreApi.readNamespacedPod(podName, namespace);
      // Pod still exists, wait and retry
      await sleep(1000);
    } catch (error: unknown) {
      const err = error as { response?: { statusCode?: number } };
      if (err.response?.statusCode === 404) {
        // Pod is gone
        return true;
      }
      throw error;
    }
  }

  return false; // Timeout
}

/**
 * Wait for node to have no pods (excluding system pods)
 */
export async function waitForNodeEmpty(
  nodeName: string,
  ignoreDaemonSets: boolean = true,
  timeoutMs: number = 300000
): Promise<boolean> {
  const startTime = Date.now();

  while (Date.now() - startTime < timeoutMs) {
    const pods = await getPodsOnNode(nodeName, ignoreDaemonSets);

    // Filter out completed/failed pods
    const activePods = pods.filter(
      (p) => p.phase !== "Succeeded" && p.phase !== "Failed"
    );

    if (activePods.length === 0) {
      console.log(`[K8s] Node ${nodeName} is empty`);
      return true;
    }

    console.log(
      `[K8s] Node ${nodeName} still has ${activePods.length} pods, waiting...`
    );
    await sleep(2000);
  }

  return false; // Timeout
}

/**
 * Delete a pod directly (bypasses PDB)
 */
export async function deletePod(
  podName: string,
  namespace: string,
  gracePeriodSeconds: number = 0
): Promise<void> {
  console.log(`[K8s] Force deleting pod: ${namespace}/${podName}`);

  await coreApi.deleteNamespacedPod(
    podName,
    namespace,
    undefined, // pretty
    undefined, // dryRun
    gracePeriodSeconds
  );

  console.log(`[K8s] Pod ${namespace}/${podName} deleted`);
}

/**
 * Get the current status of a node
 */
export async function getNodeStatus(nodeName: string): Promise<{
  exists: boolean;
  schedulable: boolean;
  ready: boolean;
}> {
  try {
    const response = await coreApi.readNode(nodeName);
    const node = response?.body || response;

    const conditions = node.status?.conditions || [];
    const readyCondition = conditions.find((c) => c.type === "Ready");

    return {
      exists: true,
      schedulable: node.spec?.unschedulable !== true,
      ready: readyCondition?.status === "True",
    };
  } catch {
    return {
      exists: false,
      schedulable: false,
      ready: false,
    };
  }
}

/** Helper to sleep */
function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
