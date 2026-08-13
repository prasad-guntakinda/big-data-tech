# Architecture



## Driver:





### Cluster Mode:

- the Master will pick a random worker (e.g., spark-worker-1) and spin up the Driver JVM inside that machine's OS. 
- When that remote Driver initializes, it will look for the exact directory path specified in your spark-defaults.conf file: file:///tmp/spark-events to log the events.


1. The Dynamic Nature of the "Driver" RoleIn big data environments, a virtual machine's role is not permanently hardcoded.Right now, you are executing your presentation demo in client mode, meaning the Driver lives on spark-master.However, if a member of your team asks you to demonstrate cluster mode mid-presentation, you will change the submit command flag to --deploy-mode cluster.The moment you switch to cluster mode, the Master will pick a random worker (e.g., spark-worker-1) and spin up the Driver JVM inside that machine's OS. When that remote Driver initializes, it will look for the exact directory path specified in your spark-defaults.conf file: file:///tmp/spark-events [1.0]. If that folder does not exist on that specific worker node, your entire application will immediately crash with a fatal FileNotFoundException.By proactively creating /tmp/spark-events on every VM, you guarantee that no matter which node is selected to host a Driver, the file system is structurally prepared to receive the log stream.2. Safeguarding the Unified Config Architecture (spark-defaults.conf)During Phase 2 of your cluster configuration setup, you explicitly created a single, unified spark-defaults.conf file and synchronized it verbatim to all worker nodes:propertiesspark.eventLog.enabled           true
spark.eventLog.dir               file:///tmp/spark-events
Use code with caution.Because every worker node has this configuration block loaded into its environment memory space, you must align the underlying hardware file systems across all nodes. If a developer accidentally launches a local application context or test script directly from spark-worker-2, Spark will automatically parse that default configuration file, attempt to write to /tmp/spark-events, and fail if the directory is missing.Summary Checklist for Your Team SlidesUse this clear explanation to show your team that you designed the infrastructure for flexibility and high availability:In Client Mode: Only the Master node uses its local /tmp/spark-events directory. The worker folders remain completely empty.In Cluster Mode: Any worker node can instantly transform into the Driver node. Pre-creating the directory prevents file-not-found errors during dynamic resource allocation.The Golden Rule of Distributed Infrastructure: Always ensure identical paths exist across all physical servers so that configurations can remain perfectly uniform.

---

## Worker Node, Executors and Shuffle Service:

- __Worker Node(1)__: A physical VM or container instance (e.g., IBM Fyre VM,EC2).
- __External Shuffle Service(1)__: A single, long-running daemon per Worker Node 
- __Executors (N)__: Multiple isolated JVM processing containers running inside that same Worker Node.

![shuffle_service_explanation](./images/shuffle_service_explanation.png)

### How Multiple Executors are Triggered?

Whether a worker node spawns one or multiple executors depends entirely on your resource request configurations during `spark-submit`.

#### Scenario A: One Large Executor (Default Behavior)

- If your Worker node has `6 CPU Cores` and `8 GB of RAM`, and you run your submit command without specifying core caps, Spark will consume the entire machine as a single giant container: `--executor-memory 6G --executor-cores 6`
- Result: ` 1 Worker Node ->  1 Executor JVM running 6 parallel tasks` 

#### Scenario B: Multiple Smaller Executors (Production Best Practice)

- If you want to split that exact same hardware into smaller, isolated processing boxes to prevent JVM garbage collection pauses, you can scale the configuration down:
`--executor-memory 2G --executor-cores 2
`
- Result: `1 Worker Node -> 3 distinct Executor JVMs` running side-by-side on the same machine. 
- Each executor owns its own isolated slice of memory (2GB) and CPU (2 cores).


### The Functional Mapping & Interaction

#### 1. The Isolation Barrier (Executors):

- Executors are short-lived, transient workers. 
- They do not know that other executors exist on the same machine. They receive tasks from the Driver, process data, and write their shuffle output files to different folders inside the local disk (e.g., /tmp/spark-local/block-exec1 vs /tmp/spark-local/block-exec2).

#### 2. The Unified Traffic Controller (Shuffle Service):

- Because executors are isolated, they do not talk to each other. 
- Instead, the single __External Shuffle Service (ESS)__ acts as the local directory manager.
- When Executor `1, 2, or 3` finishes a shuffle write step, they all register their file paths with the same local Shuffle Service.
- When a remote machine needs a data block from any executor on this VM, it makes a single network call to `port 7337 (the ESS port)`. The Shuffle Service looks up its unified registry table, grabs the file from disk, and handles the outgoing network stream.


---

## Data flow and Communication b/w Driver, Executors, Shuffle Service

- __Executors do not send massive processing data back to the Driver.__ Doing so would instantly crash the Driver with an Out Of Memory (OOM) error. Instead, Spark uses a complete separation of concerns: 
- the Driver handles control metadata, while the __Executors and Shuffle Service handle the actual heavy data payloads.__


### 1. Do Executors Return Output to the Driver?
- __No, except for tiny final results.__

#### During Intermediate Stages (The Shuffle): 
- Executors never send data back to the Driver. 
- When your script runs a `groupBy` or `repartition`, the executors write `100%` of that data to local disk files. They only send a tiny metadata packet (a heartbeat) to the Driver saying: "I am done with Task 1, and my output is sitting on Worker 1's disk."

#### At the Very End (The Action): 
- The only time data goes to the Driver is when your code explicitly requests it via an action like .`collect()`. 
- Even then, Spark only sends the highly aggregated, final reduced data (in your demo script, a tiny matrix of just 100 final rows).

### 2. Does the Shuffle Service Interact with Executors or Only Disk?

- The Shuffle Service interacts with both, but at different times.
- Executors talk to the local Shuffle Service to register files, but remote Executors talk to the Shuffle Service to read files from one VM to another VM. 
- The Shuffle Service never directly pulls raw data out of a running Executor's live memory.
- Here is the exact nature of those interactions:

#### 1. Local Interaction (Registration): 
- When a local Executor finishes writing a shuffle block to the disk, it tells the local Shuffle Service: "Hey, I just saved a file at /tmp/spark/block_01. Please map it." 

#### 2 Disk Interaction (Reading): 
- The Shuffle Service then turns around and reads that file directly from the local disk.

#### 3. Remote Interaction (Streaming): 
- The Shuffle Service streams those bytes across the network interface directly into the memory of a remote Executor on another VM.

### 3. Definitive Data Flow & Communication Map:

- This communication matrix maps out exactly who talks to whom, using what protocol, and what data is exchanged.

```text
+------------------+                    (A) RPC Control Commands (Task Assignments)

|    Driver JVM    |<==================================================================+
+--------+---------+                                                                   |

         |                                                                             |
         | (D) Tiny Final Result Payload via RPC                                       |
         |     (Only on explicit .collect() action)                                    |
         v                                                                             |
+=======================================+     +========================================v+

|   IBM FYRE VM #2 (WORKER NODE 1)      |     |    IBM FYRE VM #3 (WORKER NODE 2)       |
|                                       |     |                                         |
|  +--------------+                     |     |  +--------------+                       |
|  | Local        | (A) Task Execution  |     |  | Remote       |                       |
|  | Executor JVM |                     |     |  | Executor JVM |                       |
|  +------+-------+                     |     |  +------+-------+                       |
|         |                             |     |         ^                               |
|         | (B) Writes                  |     |         |                               |
|         v Raw Data                    |     |         | (C) Fetches Shuffle Blocks    |
|  +--------------+                     |     |         |     over Network (Port 7337)  |
|  |  Local Disk  |<---------------+    |     |         |                               |
|  +--------------+                |    |     |         |                               |
|                                  |    |     |         |                               |
|  +---------------------------+   |    |     |         |                               |
|  | External Shuffle Service  |---+    |     |         |                               |
|  | (Reads files from Disk)   |========================+                               |
|  +---------------------------+ (C) Stream Data over Network Card                      |
+=======================================+     +=========================================+

```

#### Step A: Control Plane Communication (Driver -> Executors):
- The Driver sends serialized tasks to all Executors over network RPC connections. The Executors process the rows in memory.

#### Step B: Local Data Storage (Executor -> Disk -> Shuffle Service):
- The local Executor on VM #2 writes its heavy shuffle blocks onto the Local Disk. Once the file settles on the disk, the Executor passes a tiny string pointer to the local External Shuffle Service, saying: "I am tracking my files here; handle them from now on." 

#### Step C: The Cross-Network Shuffle (Shuffle Service -> Remote Executor):

- The Driver launches the next stage on VM #3. The remote Executor on VM #3 needs the data that was generated on VM #2.It bypasses the local Executor on VM #2 entirely.It sends a network fetch request to the External Shuffle Service on VM #2.
- The Shuffle Service opens the local disk file, reads the raw bytes, and streams them across the physical Fyre network wire directly into the memory of the Remote Executor on VM #3

####  Step D: Final Resolution (Remote Executor -> Driver):

- The remote Executor on VM #3 runs the final aggregation over the data it collected. It takes the resulting 100 rows and sends them over an RPC connection back to the Driver to complete your `collect()` command.


### Summary:
- Executors write processing data locally to the Disk to avoid choking the Driver.
- The Shuffle Service acts as a middleman file-server, it reads those disk blocks and sends them directly to whichever remote Executor needs them next. The Driver only watches this happen via metadata updates, until the very last step when it collects the final, tiny summarized answer."


---



