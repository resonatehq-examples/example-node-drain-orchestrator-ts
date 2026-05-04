<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/banner-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="./assets/banner-light.png">
    <img alt="Node Drain Orchestrator — Resonate example" src="./assets/banner-dark.png">
  </picture>
</p>

# Kubernetes Node drain orchestrator

**Durable Kubernetes node draining with crash recovery and human-in-the-loop**

Resonate TypeScript SDK Example

## What This Demonstrates

- **Crash recovery**: Kill the orchestrator mid-drain; it resumes exactly where it left off
- **Checkpointed progress**: Each node drain is a durable checkpoint
- **Human-in-the-loop**: When a PDB blocks eviction, the workflow pauses for human decision
- **PDB-aware eviction**: Respects Pod Disruption Budgets by default

## The Problem

Draining Kubernetes nodes for maintenance or upgrades is error-prone:

```
$ kubectl drain node-2 --ignore-daemonsets
node/node-2 cordoned
evicting pod default/critical-app-abc123
error when evicting pods "critical-app-abc123" (will retry after 5s):
Cannot evict pod as it would violate the pod's disruption budget.
evicting pod default/critical-app-abc123
error when evicting pods...
^C  # frustrated operator kills the script

# Now what? Which pods were evicted? Is the node safe to upgrade?
```

The drain operation fails partway through. You've lost track of:

- Which pods were successfully evicted
- Whether the node is safe to take offline
- What to do about the PDB violation

Traditional solutions involve complex state machines, database tables, or manual runbooks. None of them survive a crash.

## The Solution

With Resonate, the drain orchestrator is a simple workflow that:

1. **Checkpoints after each step** - progress survives crashes
2. **Blocks on human decisions** - when a PDB prevents eviction, wait for operator input
3. **Resumes automatically** - restart the worker and it picks up where it left off

```typescript
function* drainAllNodes(
  ctx: Context,
  operationId: string,
  options: DrainOptions,
) {
  const nodes = yield* ctx.run(getWorkerNodes); // Checkpointed

  for (const node of nodes) {
    const result = yield* ctx.run(drainSingleNode, node, options); // Checkpointed

    if (!result.success) {
      // Create blocking promise - workflow pauses here
      const decision = yield* ctx.promise<HumanDecision>({});

      // When human resolves the promise, workflow continues
      if (decision === "skip") continue;
      if (decision === "abort") break;
      if (decision === "force") yield* ctx.run(forceDrain, node);
    }
  }
}
```

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    Resonate Server                       │
│                   (localhost:8001)                       │
└─────────────────────────────────────────────────────────┘
                          │
            ┌─────────────┴─────────────┐
            │                           │
            ▼                           ▼
┌──────────────────────┐    ┌──────────────────────┐
│   Drain Orchestrator │    │      HTTP Gateway    │
│      (Worker)        │    │    (Status/Control)  │
│                      │    │                      │
│  • drainAllNodes()   │    │  GET /status         │
│  • drainNode()       │    │  POST /drain         │
│  • evictPod()        │    │  POST /skip/:id      │
└──────────────────────┘    └──────────────────────┘
            │
            ▼
┌──────────────────────────────────────────────────────────┐
│                  Kind/Minikube Cluster                    │
│  ┌────────┐  ┌────────┐  ┌────────┐                      │
│  │ node-1 │  │ node-2 │  │ node-3 │                      │
│  │ (cp)   │  │ (work) │  │ (work) │                      │
│  └────────┘  └────────┘  └────────┘                      │
└──────────────────────────────────────────────────────────┘
```

## Prerequisites

- [Node.js](https://nodejs.org/) 18+
- [Kind](https://kind.sigs.k8s.io/) - Kubernetes in Docker
- [kubectl](https://kubernetes.io/docs/tasks/tools/)
- [Resonate CLI](https://docs.resonatehq.io/get-started/quickstart)

## How to run

### 1. Clone and install

```bash
git clone https://github.com/resonatehq-examples/example-node-drain-orchestrator-ts
cd example-node-drain-orchestrator-ts
npm install
```

### 2. Create the Kind cluster

```bash
./scripts/setup-cluster.sh
```

This creates a 3-node cluster (1 control plane + 2 workers).

### 3. Deploy test workloads

```bash
./scripts/deploy-workloads.sh
```

This deploys:

- `simple-app`: 4 pods, no PDB, quick termination
- `pdb-protected-app`: 3 pods with PDB (allows 1 unavailable)
- `critical-app`: 2 pods with blocking PDB (allows 0 unavailable)
- `long-running-job`: Pod with 5-minute termination grace period
- `node-monitor`: DaemonSet on all nodes

### 4. Start the Resonate server

```bash
resonate serve
```

### 5. Start the worker and gateway

```bash
# Terminal 1
npm run worker

# Terminal 2
npm run gateway
```

### 6. Trigger a drain operation

```bash
curl -X POST http://localhost:3000/drain
```

### 7. Watch the progress

```bash
curl http://localhost:3000/status
```

## Testing Failure Scenarios

### Crash Recovery

1. Start a drain: `curl -X POST http://localhost:3000/drain`
2. While draining, kill the worker (Ctrl+C)
3. Restart the worker: `npm run worker`
4. The drain resumes from the last checkpoint

### PDB Blocking

1. The `critical-app` has a PDB that blocks all evictions
2. When the drain reaches this app, the workflow pauses
3. Watch the worker logs - you'll see:
   ```
   [Drain] Promise ID for decision: <promise-id>
   [Drain] Resolve with: skip, retry, abort, or force
   ```
4. Copy the promise ID from the logs
5. Make a decision using the promise ID:

   ```bash
   # Skip this node (move to next)
   curl -X POST http://localhost:3000/skip/<promise-id>

   # Force drain (bypasses PDB, force-deletes pods)
   curl -X POST http://localhost:3000/force/<promise-id>

   # Abort the operation (stops everything)
   curl -X POST http://localhost:3000/abort/<promise-id>

   # Retry the drain (same options - only helps if you manually fixed something)
   curl -X POST http://localhost:3000/retry/<promise-id>
   ```

**Recommendation for demo:** Use `force` to show bypassing PDB protection, or `skip` to show moving past a problematic node.

### Timeout Handling

1. The `long-running-job` has a 5-minute termination grace period
2. The default eviction timeout is 1 minute
3. If it times out, the workflow blocks for human decision

## API Reference

| Endpoint               | Method | Description                                              |
| ---------------------- | ------ | -------------------------------------------------------- |
| `/health`              | GET    | Health check                                             |
| `/status`              | GET    | Get current operation status (queries Resonate)          |
| `/status/:operationId` | GET    | Get specific operation status by ID                      |
| `/drain`               | POST   | Start drain operation                                    |
| `/decision`            | POST   | Make human decision (JSON body: `{decision, promiseId}`) |
| `/skip/:promiseId`     | POST   | Skip a blocked node                                      |
| `/abort/:promiseId`    | POST   | Abort current operation                                  |
| `/force/:promiseId`    | POST   | Force drain blocked node                                 |
| `/retry/:promiseId`    | POST   | Retry drain on blocked node                              |

**Note:** Get the `promiseId` from the worker logs when the workflow blocks for human input.

**Example:**

```bash
# Get current operation status
curl http://localhost:3000/status

# Get specific operation status
curl http://localhost:3000/status/drain-1234567890
```

## Key Resonate Patterns Used

### 1. Checkpointed Operations (`ctx.run`)

```typescript
// Each step is durably recorded
const nodes = yield * ctx.run(getWorkerNodes);
const result = yield * ctx.run(drainSingleNode, node, options);
```

### 2. Human-in-the-Loop (`ctx.promise`)

```typescript
// Create a blocking promise that waits for human input
const decision = yield * ctx.promise<HumanDecision>({});

// Workflow pauses here until promise is resolved via HTTP API
const choice = yield * decision;
```

### 3. Worker/Gateway Separation

- **Worker**: Runs the durable workflows (stateless - just executes functions)
- **Gateway**: HTTP API for triggering workflows and resolving promises
- **State**: Lives in Resonate server, not in worker/gateway memory (survives crashes)

## Cleanup

```bash
./scripts/cleanup.sh
```

## Learn More

- [Resonate Documentation](https://docs.resonatehq.io)
- [Human-in-the-Loop Pattern](https://docs.resonatehq.io/get-started/examples/human-in-the-loop)
- [TypeScript SDK Reference](https://docs.resonatehq.io/develop/typescript)

## Related Examples

- [example-human-in-the-loop-ts](https://github.com/resonatehq-examples/example-human-in-the-loop-ts) - Simpler human-in-the-loop example
- [example-durable-sleep-ts](https://github.com/resonatehq-examples/example-durable-sleep-ts) - Durable timers and sleep
