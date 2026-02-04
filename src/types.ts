/**
 * Type definitions for the Node Drain Orchestrator
 */

/** Options for drain operations */
export interface DrainOptions {
  /** Timeout in milliseconds for each pod eviction */
  evictionTimeout: number;
  /** Timeout in milliseconds for waiting for node to be empty */
  drainTimeout: number;
  /** Whether to ignore DaemonSet pods */
  ignoreDaemonSets: boolean;
  /** Whether to delete local data (emptyDir volumes) */
  deleteLocalData: boolean;
  /** Whether to force drain even if PDBs block */
  force: boolean;
  /** Grace period to give pods for termination (seconds) */
  gracePeriod: number;
}

/** Default drain options */
export const DEFAULT_DRAIN_OPTIONS: DrainOptions = {
  evictionTimeout: 60000, // 1 minute per pod
  drainTimeout: 300000, // 5 minutes per node
  ignoreDaemonSets: true,
  deleteLocalData: true,
  force: false,
  gracePeriod: 30,
};

/** Result of draining a single node */
export interface NodeDrainResult {
  node: string;
  success: boolean;
  startedAt: string;
  completedAt?: string;
  podsEvicted: number;
  error?: string;
  blockedBy?: PodInfo;
}

/** Result of the entire drain operation */
export interface DrainOperationResult {
  operationId: string;
  status: "in_progress" | "completed" | "failed" | "blocked";
  startedAt: string;
  completedAt?: string;
  nodes: NodeDrainResult[];
  currentNode?: string;
  blockingPromiseId?: string;
}

/** Information about a pod */
export interface PodInfo {
  name: string;
  namespace: string;
  nodeName: string;
  phase: string;
  isControlledByDaemonSet: boolean;
  hasPDB: boolean;
  terminationGracePeriod: number;
}

/** Information about a node */
export interface NodeInfo {
  name: string;
  isControlPlane: boolean;
  isSchedulable: boolean;
  podCount: number;
  labels: Record<string, string>;
}

/** Human decision when drain is blocked */
export type HumanDecision = "skip" | "retry" | "abort" | "force";

/** Drain operation state stored in context */
export interface DrainState {
  operationId: string;
  options: DrainOptions;
  nodesToDrain: string[];
  completedNodes: string[];
  currentNode?: string;
  results: NodeDrainResult[];
  status: "pending" | "in_progress" | "blocked" | "completed" | "failed";
}

/** Gateway status response */
export interface StatusResponse {
  operationId?: string;
  status: "idle" | "in_progress" | "blocked" | "completed" | "failed";
  currentNode?: string;
  completedNodes?: string[];
  pendingNodes?: string[];
  blockingPromiseId?: string;
  results?: NodeDrainResult[];
  message?: string;
  startedAt?: string;
  completedAt?: string;
}

/** Gateway start drain request */
export interface StartDrainRequest {
  options?: Partial<DrainOptions>;
  nodeSelector?: Record<string, string>;
}
