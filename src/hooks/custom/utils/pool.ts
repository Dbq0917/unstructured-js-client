/**
 * Status of a single shard in a split batch.
 * - `pending`: not picked up by any worker yet.
 * - `claimed`: a worker owns it and is sending it.
 * - `done`: finished successfully, must never be sent again.
 * - `failed`: finished with an error, only this shard may be retried.
 */
export type ShardStatus = "pending" | "claimed" | "done" | "failed";

/**
 * Ledger for a split batch. It is the single, serial mutation point for
 * shard state: every shard is claimed exactly once before it is sent and
 * backfilled (done/failed) as soon as its own request finishes, so the
 * same shard is never sent twice and a finished shard is never re-run.
 */
export class ShardLedger {
  private readonly statuses: ShardStatus[];

  constructor(shardCount: number) {
    this.statuses = new Array<ShardStatus>(shardCount).fill("pending");
  }

  /**
   * Atomically moves a shard from `pending` to `claimed`.
   * @param index - The shard index.
   * @returns `true` when the caller now owns the shard and may send it,
   * `false` when the shard was already claimed or finished.
   */
  claim(index: number): boolean {
    if (this.statuses[index] !== "pending") {
      return false;
    }
    this.statuses[index] = "claimed";
    return true;
  }

  /**
   * Backfills a shard as successfully finished.
   * @param index - The shard index.
   */
  recordDone(index: number): void {
    this.statuses[index] = "done";
  }

  /**
   * Backfills a shard as failed.
   * @param index - The shard index.
   */
  recordFailed(index: number): void {
    this.statuses[index] = "failed";
  }

  /**
   * Checks whether a shard finished successfully.
   * @param index - The shard index.
   * @returns `true` when the shard is done.
   */
  isDone(index: number): boolean {
    return this.statuses[index] === "done";
  }

  /**
   * Counts the shards that finished successfully.
   * @returns The number of done shards.
   */
  doneCount(): number {
    return this.statuses.filter((status) => status === "done").length;
  }
}

/**
 * Runs shard tasks on a fixed pool of workers. Exactly
 * `min(workerCount, tasks.length)` workers are started and each worker is
 * reused for as many tasks as it can pull from the shared queue, so the
 * number of concurrent sends never exceeds `workerCount`. When a task
 * throws, no new tasks are dispatched and the first error is rethrown
 * after the in-flight tasks settle.
 *
 * @param tasks - The shard tasks to run.
 * @param workerCount - The fixed number of workers in the pool.
 * @param runTask - The function executing a single shard. It receives the
 * task, its index and the id of the pooled worker running it.
 * @returns A promise that resolves when all tasks finished, or rejects
 * with the first task error.
 */
export async function runWithWorkerPool<T>(
  tasks: T[],
  workerCount: number,
  runTask: (task: T, index: number, workerId: number) => Promise<void>
): Promise<void> {
  let nextIndex = 0;
  let firstError: unknown = null;
  const poolSize = Math.max(1, Math.min(workerCount, tasks.length));

  const workers = Array.from({ length: poolSize }, async (_, workerId) => {
    while (firstError === null && nextIndex < tasks.length) {
      const index = nextIndex++;
      try {
        await runTask(tasks[index] as T, index, workerId);
      } catch (error) {
        if (firstError === null) {
          firstError = error;
        }
        return;
      }
    }
  });

  await Promise.all(workers);

  if (firstError !== null) {
    throw firstError;
  }
}
