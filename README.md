# go-distributed-systems
This repository contains my solutions for MIT-6.5840 labs as part of go distributed systems learning.

## Labs

### Lab-1: MapReduce

Implemented a MapReduce coordinator and worker system. The coordinator divides the job into map and reduce tasks, assigns tasks to workers over RPC, tracks completion, and starts the reduce phase after all map tasks finish.

#### Task Model

Workers and the coordinator exchange a `Task` value with these fields:

| Field | Purpose |
| --- | --- |
| `Id` | Task identifier, numbered within its phase. |
| `Type` | `Map`, `Reduce`, `Wait`, or `Exit`. |
| `Filename` | Input filename for a map task; unused by reduce tasks. |
| `NMap` | Number of map tasks, included in reduce tasks so reducers know which intermediate files to read. |
| `NReduce` | Number of reduce tasks, included in map tasks so mappers know how many output partitions to create. |

Separately, the coordinator stores each task in a `TaskTrack`, with a status of `Idle`, `InProgress`, or `Completed` and a lease expiration time.

#### Coordinator and Worker Flow

1. `MakeCoordinator` stores the input files and creates one idle map task per file.
2. A worker calls `Coordinator.GetTask`. The coordinator assigns an idle map task, marks it `InProgress`, and returns its task details.
3. The worker runs the map function, partitions key-value pairs by key hash, and writes intermediate files for the reduce tasks. It then calls `Coordinator.CompleteMapTask`.
4. Once all map tasks are complete, the coordinator creates the reduce tasks. Workers request them through `GetTask`, read their intermediate files, run the reduce function, write output, and report completion through `Coordinator.CompleteReduceTask`.
5. If work is still pending but no task is currently idle, the coordinator returns `Wait`; the worker sleeps for one second and asks again. When all tasks are complete, it returns `Exit`.

```mermaid
sequenceDiagram
	participant C as Coordinator
	participant W as Worker
	C->>C: MakeCoordinator creates map tasks
	loop Until coordinator returns Exit
		W->>C: GetTask
		alt Idle task available
			C->>W: Map or Reduce task
			W->>W: Execute task and write files
			alt Map task
				W->>C: CompleteMapTask
				C->>C: When all maps complete, create reduce tasks
			else Reduce task
				W->>C: CompleteReduceTask
			end
		else Tasks pending, none idle
			C->>W: Wait
			W->>W: Sleep 1 second, then request again
		else All tasks complete
			C->>W: Exit
		end
	end
```

#### Task Leases

When assigning a task, the coordinator sets its lease to expire after 10 seconds. On a later `GetTask` request, an expired `InProgress` task is made `Idle` and can be reassigned. The lease is not renewed during execution, so a task that runs longer than 10 seconds may be assigned to another worker and run more than once.

### Lab-2: Key/Value Service and Locks

Implemented a concurrent key/value service and a distributed lock built on top of it. The server stores each key's value and version in memory and protects access with a mutex.

#### Key/Value Client and Server

The **server** (`KVServer`) owns the authoritative key/value map. It handles `Get` and `Put` RPCs, checks versions, and updates records atomically under a mutex. The **client** (`Clerk`) is the caller-side API: it sends those RPCs to the server, retries calls that do not receive a response, and reports ambiguous write outcomes as `ErrMaybe`. The clerk does not store the authoritative values or decide whether a versioned write succeeds; the server does.

#### Versioned Key/Value Operations

The service exposes `Get` and conditional `Put` operations:

| Operation | Behavior |
| --- | --- |
| `Get(key)` | Returns the value and version, or `ErrNoKey` if the key does not exist. |
| `Put(key, value, version)` | Creates a missing key when `version` is `0`; otherwise updates an existing key only when its current version matches. A successful write increments the version. |

The version check makes `Put` an atomic compare-and-swap operation: concurrent writes based on the same version cannot both succeed. The clerk retries RPCs that do not receive a response. If a retry gets `ErrVersion` after an earlier request may have been applied, it returns `ErrMaybe` because the write outcome is uncertain.

#### Lock Operations

Each lock name maps to a key in the key/value service. `MakeLock` initializes the key to `UL` (unlocked), or uses the existing key when another client has already initialized it. `Acquire` reads the key and uses a version-checked `Put` to change `UL` to a locked value containing the lock handle's owner token. It waits and retries if another owner holds the lock. `Release` changes the value back to `UL` only if the stored owner token matches its own.

Because acquisition and release use conditional writes, concurrent clients coordinate through the KV server rather than shared process memory. The tests exercise versioned puts, concurrent clients, unreliable RPCs, nested locks, and mutual exclusion.
