import { RedisClient as BunRedisClient } from "bun";

/**
 * Options for initializing the RedisQ client.
 * You can either provide a Redis client instance or connection details.
 */
export type QueueOptions =
    | {
          /** A Bun Redis client instance. */
          redis: BunRedisClient;
      }
    | {
          /** Redis server host. */
          host: string;
          /** Redis server port. */
          port: string;
          /**
           * Redis server user. It goes into a `redis://` URL as given, so
           * percent-encode it (`encodeURIComponent`) when it can contain
           * URL-reserved characters such as `@`, `/`, `:` or `#`.
           */
          user?: string;
          /**
           * Redis server password. It goes into a `redis://` URL as given,
           * so percent-encode it (`encodeURIComponent`) when it can contain
           * URL-reserved characters such as `@`, `/`, `:` or `#`.
           */
          password?: string;
          /**
           * Namespace for all Redis keys: 1-64 characters from
           * `a-z A-Z 0-9 _ : -`.
           * @default "rsmq"
           */
          namespace?: string;
          /** Whether to use TLS for the connection. */
          tls?: boolean;
      };

/**
 * Options for creating a new queue.
 * The options are different for regular and batch queues.
 */
export type CreateQueueOptions<QueueName extends string = string> =
    QueueName extends `${string}:batch`
        ? {
              /**
               * The name of the queue. Must end with `:batch` for batch queues.
               * @example "my-queue:batch"
               */
              qname: QueueName;
              /** Maximum message size in bytes.
               * @default 65536
               */
              maxsize?: number;
              /**
               * Maximum number of retries for a message.
               * `0` = no retry, `-1` = unlimited, `n` = max retries.
               * @default 0
               */
              maxRetries?: number;
              /**
               * Maximum backoff time in seconds for exponential backoff.
               * @default 30
               */
              maxBackoffSeconds?: number;
              /**
               * Batch processing interval, in minutes.
               *
               * Internally converted to a native cron expression and scheduled
               * via `Bun.cron`. Supported values:
               * - `< 60`: fires every N minutes (`*\/N * * * *`)
               * - exact multiple of `60` (and `< 1440`): fires every N hours (`0 *\/N * * *`)
               * - exact multiple of `1440`: fires every N days (`0 0 *\/N * *`)
               *
               * @default 60
               */
              every?: number;
          }
        : {
              /**
               * The name of the queue.
               * @example "my-queue"
               */
              qname: QueueName;
              /** Maximum message size in bytes.
               * @default 65536
               */
              maxsize?: number;
              /**
               * Maximum number of retries for a message.
               * `0` = no retry, `-1` = unlimited, `n` = max retries.
               * @default 0
               */
              maxRetries?: number;
              /**
               * Maximum backoff time in seconds for exponential backoff.
               * @default 30
               */
              maxBackoffSeconds?: number;
          };

/**
 * Attributes of a queue.
 */
export interface QueueAttributes {
    /** Maximum message size in bytes. */
    maxsize: number;
    /** Timestamp when the queue was created. */
    created: number;
    /** Number of pending messages in the queue. */
    msgs: number;
    /** Whether the queue is a batch queue. */
    isBatch: boolean;
    /** Maximum number of retries for a message. */
    maxRetries: number;
    /** Maximum backoff time in seconds for exponential backoff. */
    maxBackoffSeconds: number;
    /** Batch processing interval, in minutes (for batch queues only). */
    every?: number;
}

/**
 * Options for sending a message to a regular queue.
 */
export interface SendMessageOptions {
    /** The name of the queue. */
    qname: string;
    /** The message content. */
    message: string;
    /** Optional delay in milliseconds before the message is processed. */
    delay?: number;
}

/**
 * Options for sending a message to a batch queue.
 */
export interface SendBatchMessageOptions {
    /** The name of the batch queue. */
    qname: string;
    /**
     * The ID of the batch. Messages with the same `batchId` are processed together.
     */
    batchId: string;
    /** The message content. */
    message: string;
}

/**
 * A message received from a regular queue.
 */
export interface Message {
    /** The unique ID of the message. */
    id: string;
    /** The message content. */
    message: string;
    /** Timestamp when the message was sent. */
    sent: number;
    /** The current attempt number (1-based). */
    attempt: number;
}

/**
 * A batch of messages received from a batch queue.
 */
export interface BatchMessage {
    /** The ID of the batch. */
    batchId: string;
    /** Array of messages in the batch. */
    messages: Omit<Message, "attempt">[];
    /** Timestamp when the batch was created. */
    sent: number;
    /** The current attempt number for the batch (1-based). */
    attempt: number;
}

/**
 * Options for a worker.
 */
export interface WorkerOptions {
    /** Suppresses error logging. */
    silent?: boolean;
    /**
     * How long, in milliseconds, a message or batch may run before the queue
     * treats its worker as gone (a crash or a deploy) and hands it out again.
     * Set it above the longest run the handler can take, or a slow run is
     * handed out twice.
     * @default 900000 (15 minutes)
     */
    visibilityTimeoutMs?: number;
}

interface StoredMessage {
    id: string;
    message: string;
    sent: number;
    attempt: number;
}

interface StoredBatchMeta {
    batchId: string;
    sent: number;
    attempt: number;
}

const MAXSIZE_CACHE_TTL_MS = 5_000;

/**
 * Queue names and namespaces become Redis keys and SCAN patterns, so they
 * may not contain glob characters (`*`, `?`, `[`, `]`, `\`) or whitespace.
 */
const QUEUE_NAME_PATTERN = /^[a-zA-Z0-9_:-]{1,160}$/;
const NAMESPACE_PATTERN = /^[a-zA-Z0-9_:-]{1,64}$/;
const MAX_BATCH_ID_LENGTH = 256;
/** First wait after an empty poll; doubles on each further empty poll. */
const MIN_IDLE_MS = 50;
/** Longest wait between polls of an empty queue (and after a Redis error). */
const MAX_IDLE_MS = 1000;
/** How often one process promotes a queue's due delayed messages. */
const PROMOTE_INTERVAL_MS = 250;
/** How often one process returns a queue's stale claims to the queue. */
const RECLAIM_INTERVAL_MS = 30_000;
/**
 * How long a claimed message or batch may run before another pass treats
 * its worker as gone (a crash or a deploy) and hands it out again.
 */
const DEFAULT_VISIBILITY_TIMEOUT_MS = 15 * 60_000;

/**
 * Pops up to ARGV[1] ids and records each as claimed at ARGV[2] in the
 * processing set, in one step, so a stop between the pop and the handler's
 * end never loses track of a message.
 * KEYS: queue, processing.
 */
const CLAIM_MESSAGES = `
local ids = redis.call('RPOP', KEYS[1], ARGV[1])
if not ids then return {} end
for _, id in ipairs(ids) do redis.call('ZADD', KEYS[2], ARGV[2], id) end
return ids`;

/**
 * Drops finished messages: their bodies and their claims.
 * KEYS: messages, processing. ARGV: ids.
 */
const ACK_MESSAGES = `
for _, id in ipairs(ARGV) do
    redis.call('HDEL', KEYS[1], id)
    redis.call('ZREM', KEYS[2], id)
end
return #ARGV`;

/**
 * Moves a claimed message to the delayed set with its updated body, only
 * while this worker still holds the claim.
 * KEYS: messages, processing, delayed. ARGV: id, body, deliverAt.
 */
const RETRY_MESSAGE = `
if redis.call('ZREM', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[3], ARGV[3], ARGV[1])
return 1`;

/**
 * Returns claims older than ARGV[1] to the queue.
 * KEYS: processing, queue.
 */
const RECLAIM_MESSAGES = `
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
for _, id in ipairs(ids) do
    redis.call('ZREM', KEYS[1], id)
    redis.call('LPUSH', KEYS[2], id)
end
return #ids`;

/**
 * Stores a batch message and marks its batch pending every time, so a batch
 * whose earlier run never finished still runs once more messages arrive.
 * KEYS: messages, batch set, batch-meta, pending-batches.
 * ARGV: id, body, batchId, meta.
 */
const SEND_BATCH_MESSAGE = `
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('SADD', KEYS[2], ARGV[1])
redis.call('HSETNX', KEYS[3], ARGV[3], ARGV[4])
redis.call('SADD', KEYS[4], ARGV[3])
return 1`;

/**
 * Claims a pending batch unless a run of it is still going.
 * KEYS: pending-batches, processing-batches. ARGV: batchId, now.
 */
const CLAIM_BATCH = `
if redis.call('ZSCORE', KEYS[2], ARGV[1]) then return 0 end
if redis.call('SREM', KEYS[1], ARGV[1]) == 0 then return 0 end
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
return 1`;

/**
 * Removes the messages a run received and releases its claim. Messages that
 * arrived during the run stay and run next pass as a fresh batch; a batch
 * with none left loses its metadata.
 * KEYS: batch set, messages, batch-meta, pending-batches, processing-batches.
 * ARGV: batchId, fresh meta, ids.
 */
const FINISH_BATCH = `
for i = 3, #ARGV do
    redis.call('SREM', KEYS[1], ARGV[i])
    redis.call('HDEL', KEYS[2], ARGV[i])
end
redis.call('ZREM', KEYS[5], ARGV[1])
if redis.call('SCARD', KEYS[1]) == 0 then
    redis.call('HDEL', KEYS[3], ARGV[1])
    redis.call('SREM', KEYS[4], ARGV[1])
    return 1
end
redis.call('HSET', KEYS[3], ARGV[1], ARGV[2])
redis.call('SADD', KEYS[4], ARGV[1])
return 0`;

/**
 * Puts a failed batch back as pending with its updated metadata, only while
 * this run still holds the claim.
 * KEYS: batch-meta, pending-batches, processing-batches. ARGV: batchId, meta.
 */
const RETRY_BATCH = `
if redis.call('ZREM', KEYS[3], ARGV[1]) == 0 then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('SADD', KEYS[2], ARGV[1])
return 1`;

/**
 * Makes every batch with metadata runnable again when no run holds it:
 * claims older than ARGV[1], and batches left neither pending nor claimed
 * (by a stop under an older version).
 * KEYS: batch-meta, pending-batches, processing-batches.
 */
const RECLAIM_BATCHES = `
local stale = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', ARGV[1])
for _, id in ipairs(stale) do
    redis.call('ZREM', KEYS[3], id)
    redis.call('SADD', KEYS[2], id)
end
local count = #stale
for _, id in ipairs(redis.call('HKEYS', KEYS[1])) do
    if redis.call('SISMEMBER', KEYS[2], id) == 0 and not redis.call('ZSCORE', KEYS[3], id) then
        redis.call('SADD', KEYS[2], id)
        count = count + 1
    end
end
return count`;

/**
 * A lightweight, type-safe Redis-based message queue for Bun.
 */
export class RedisQ {
    private redis: BunRedisClient;
    private ns: string;
    private workers: Map<string, AbortController> = new Map();
    private batchJobs: Map<string, Bun.CronJob> = new Map();
    private maxSizeCache: Map<string, { maxsize: number; expires: number }> =
        new Map();
    private isClosing = false;
    /** Idle loops of a queue waiting for work, woken early by a local send. */
    private idleWaiters: Map<string, Set<() => void>> = new Map();
    /** When each queue last promoted its due delayed messages. */
    private lastPromoted: Map<string, number> = new Map();
    /** When each queue last returned its stale claims. */
    private lastReclaimed: Map<string, number> = new Map();

    /**
     * Initializes the RedisQ client.
     * @param options - Options for initializing the client.
     */
    constructor(options: QueueOptions) {
        if ("redis" in options) {
            this.redis = options.redis;
            this.ns = "rsmq";
        } else {
            const { host, port, user, password, namespace, tls } = options;
            const protocol = tls ? "rediss" : "redis";

            if (namespace !== undefined && !NAMESPACE_PATTERN.test(namespace)) {
                throw new Error("Invalid namespace");
            }

            let auth = "";
            if (user && password) {
                auth = `${user}:${password}@`;
            } else if (password) {
                auth = `:${password}@`;
            }

            // The URL holds the password, so it is not kept on the instance,
            // where logging or inspecting the queue would print it.
            this.redis = new BunRedisClient(
                `${protocol}://${auth}${host}:${port}`,
            );
            this.ns = namespace || "rsmq";
        }
    }

    private assertQueueName(qname: string): void {
        if (typeof qname !== "string" || !QUEUE_NAME_PATTERN.test(qname)) {
            throw new Error("Invalid queue name");
        }
    }

    private getKey(qname: string, suffix = ""): string {
        return suffix ? `${this.ns}:${qname}:${suffix}` : `${this.ns}:${qname}`;
    }

    /** Runs a Lua script, so its steps happen as one atomic Redis command. */
    private script(
        source: string,
        keys: string[],
        args: (string | number)[],
    ): Promise<unknown> {
        return this.redis.send("EVAL", [
            source,
            String(keys.length),
            ...keys,
            ...args.map(String),
        ]);
    }

    /**
     * Returns the queue's `maxsize`, cached briefly so the hot send path
     * doesn't pay an extra Redis round trip per message.
     */
    private async getMaxSize(qname: string): Promise<number> {
        const cached = this.maxSizeCache.get(qname);
        if (cached && cached.expires > Date.now()) return cached.maxsize;

        const raw = await this.redis.hget(this.getKey(qname), "maxsize");
        if (raw === null || raw === undefined) {
            this.maxSizeCache.delete(qname);
            throw new Error("Queue not found");
        }

        const maxsize = Number(raw);
        this.maxSizeCache.set(qname, {
            expires: Date.now() + MAXSIZE_CACHE_TTL_MS,
            maxsize,
        });
        return maxsize;
    }

    private isBatchQueue(qname: string): boolean {
        return qname.endsWith(":batch");
    }

    /**
     * Converts a batch queue's `every` (minutes) setting into a native
     * 5-field cron expression suitable for `Bun.cron`.
     *
     * - `< 60`            -> every N minutes: `*\/N * * * *`
     * - multiple of `60`  -> every N hours:   `0 *\/N * * *`
     * - multiple of `1440`-> every N days:    `0 0 *\/N * *`
     *
     * Multiples of 1440 are checked before multiples of 60 so a full-day
     * interval (e.g. 1440, 2880) resolves to a daily expression rather than
     * an hourly one.
     */
    private buildCronExpression(everyMinutes: number): string {
        if (!Number.isInteger(everyMinutes) || everyMinutes <= 0) {
            throw new Error(
                "Invalid batch interval: `every` must be a positive whole number of minutes",
            );
        }

        if (everyMinutes < 60) {
            return `*/${everyMinutes} * * * *`;
        }

        if (everyMinutes % 1440 === 0) {
            const days = everyMinutes / 1440;
            return days === 1 ? "0 0 * * *" : `0 0 */${days} * *`;
        }

        if (everyMinutes % 60 === 0) {
            const hours = everyMinutes / 60;
            return `0 */${hours} * * *`;
        }

        throw new Error(
            "Invalid batch interval: `every` must be under 60 minutes, or an exact " +
                "multiple of 60 (hours) or 1440 (days)",
        );
    }

    /**
     * Creates a new queue with the specified options.
     * @param options - Options for creating the queue.
     * @returns `true` if the queue was created, `false` if it already exists.
     */
    async createQueue<QueueName extends string>(
        options: CreateQueueOptions<QueueName>,
    ): Promise<boolean> {
        const {
            qname,
            maxsize = 65536,
            maxRetries = 0,
            maxBackoffSeconds = 30,
        } = options;

        this.assertQueueName(qname);

        const key = this.getKey(qname);

        if (await this.redis.exists(key)) {
            return false;
        }

        const isBatch = this.isBatchQueue(qname);

        const attrs: Record<string, string | number> = {
            created: Date.now(),
            maxBackoffSeconds,
            maxRetries,
            maxsize,
            type: isBatch ? "batch" : "single",
        };

        if (isBatch && "every" in options) {
            const every = options.every ?? 60;
            // Validate eagerly so bad config fails at createQueue, not startWorker.
            this.buildCronExpression(every);
            attrs.every = every;
        }

        await this.redis.hset(key, attrs);
        return true;
    }

    /**
     * Lists all queue names.
     * @returns An array of queue names.
     */
    async listQueues(): Promise<string[]> {
        // SCAN, not KEYS: KEYS blocks the Redis server while it walks the
        // whole keyspace.
        const pattern = `${this.ns}:*`;
        const keys: string[] = [];
        let cursor = "0";

        do {
            const [nextCursor, found] = await this.redis.scan(
                cursor,
                "MATCH",
                pattern,
                "COUNT",
                500,
            );
            cursor = nextCursor as string;
            keys.push(...(found as string[]));
        } while (cursor !== "0");

        return keys
            .map((k) => k.slice(this.ns.length + 1))
            .filter((k) => !k.includes(":") || k.endsWith(":batch"));
    }

    /**
     * Gets the attributes of a queue.
     * @param qname - The name of the queue.
     * @returns The queue attributes, or `null` if the queue does not exist.
     */
    async getQueue(qname: string): Promise<QueueAttributes | null> {
        this.assertQueueName(qname);
        const key = this.getKey(qname);
        const attrs = await this.redis.hgetall(key);

        if (!attrs || Object.keys(attrs).length === 0) {
            return null;
        }

        const isBatch = attrs.type === "batch";
        const messagesKey = this.getKey(qname, "messages");
        const delayedKey = this.getKey(qname, "delayed");

        const [msgCount, delayedCount] = await Promise.all([
            this.redis.send("HLEN", [messagesKey]),
            this.redis.send("ZCARD", [delayedKey]),
        ]);

        const result: QueueAttributes = {
            created: Number(attrs.created),
            isBatch,
            maxBackoffSeconds: Number(attrs.maxBackoffSeconds),
            maxRetries: Number(attrs.maxRetries),
            maxsize: Number(attrs.maxsize),
            msgs: (msgCount as number) + (delayedCount as number),
        };

        if (isBatch && attrs.every) {
            result.every = Number(attrs.every);
        }

        return result;
    }

    /**
     * Computes the next scheduled run time for a batch queue's cron job,
     * relative to `from` (defaults to now), without starting a worker or
     * waiting on the real clock. Useful for testing/inspection.
     *
     * @param qname - The name of the batch queue.
     * @param from - The reference point to compute the next run from.
     * @returns The next `Date` the batch job would fire, or `null` if the
     *          queue does not exist or is not a batch queue.
     */
    async getNextBatchRun(
        qname: string,
        from: Date = new Date(),
    ): Promise<Date | null> {
        this.assertQueueName(qname);
        if (!this.isBatchQueue(qname)) {
            return null;
        }

        const key = this.getKey(qname);
        const attrs = await this.redis.hgetall(key);

        if (!attrs || Object.keys(attrs).length === 0) {
            return null;
        }

        const every = Number(attrs.every || 60);
        const cronExpr = this.buildCronExpression(every);

        return Bun.cron.parse(cronExpr, from);
    }

    /**
     * Deletes a queue and all its data.
     * @param qname - The name of the queue to delete.
     * @returns `true` if the queue was deleted, `false` if it did not exist.
     */
    async deleteQueue(qname: string): Promise<boolean> {
        this.assertQueueName(qname);
        this.maxSizeCache.delete(qname);

        // Only this queue's own keys. A prefix pattern such as `ns:mail*`
        // would also match the keys of `mail-notify` and `mail:batch`.
        let deleted = Number(
            await this.redis.del(
                this.getKey(qname),
                this.getKey(qname, "messages"),
                this.getKey(qname, "delayed"),
                this.getKey(qname, "queue"),
                this.getKey(qname, "batch-meta"),
                this.getKey(qname, "pending-batches"),
                this.getKey(qname, "processing"),
                this.getKey(qname, "processing-batches"),
            ),
        );

        if (this.isBatchQueue(qname)) {
            const pattern = `${this.getKey(qname, "batch")}:*`;
            let cursor = "0";

            do {
                const [nextCursor, found] = await this.redis.scan(
                    cursor,
                    "MATCH",
                    pattern,
                    "COUNT",
                    500,
                );
                cursor = nextCursor as string;
                if (found.length > 0) {
                    deleted += Number(
                        await this.redis.del(...(found as string[])),
                    );
                }
            } while (cursor !== "0");
        }

        return deleted > 0;
    }

    /**
     * Sends a message to a regular queue.
     * @param options - Options for sending the message.
     * @returns The unique ID of the message.
     */
    async sendMessage(options: SendMessageOptions): Promise<string> {
        const { qname, message, delay } = options;

        this.assertQueueName(qname);
        if (this.isBatchQueue(qname)) {
            throw new Error("Use sendBatchMessage for batch queues");
        }

        const maxsize = await this.getMaxSize(qname);

        if (Buffer.byteLength(message, "utf8") > maxsize) {
            throw new Error(`Message too large. Max size: ${maxsize}`);
        }

        const now = Date.now();
        const id = Bun.randomUUIDv7("hex", now);

        const storedMsg: StoredMessage = {
            attempt: 1,
            id,
            message,
            sent: now,
        };

        const messagesKey = this.getKey(qname, "messages");
        const encoded = this.encodeMessage(storedMsg);

        // Use pipeline for atomic operations
        if (delay && delay > 0) {
            const delayedKey = this.getKey(qname, "delayed");
            const deliverAt = now + delay;
            await Promise.all([
                this.redis.hset(messagesKey, { [id]: encoded }),
                this.redis.send("ZADD", [delayedKey, deliverAt.toString(), id]),
            ]);
        } else {
            const queueKey = this.getKey(qname, "queue");
            await Promise.all([
                this.redis.hset(messagesKey, { [id]: encoded }),
                this.redis.send("LPUSH", [queueKey, id]),
            ]);
            this.wake(qname);
        }

        return id;
    }

    /**
     * Sends a message to a batch queue.
     * @param options - Options for sending the batch message.
     * @returns The unique ID of the message.
     */
    async sendBatchMessage(options: SendBatchMessageOptions): Promise<string> {
        const { qname, batchId, message } = options;

        this.assertQueueName(qname);
        if (!this.isBatchQueue(qname)) {
            throw new Error("Use sendMessage for non-batch queues");
        }

        if (
            typeof batchId !== "string" ||
            batchId.length === 0 ||
            batchId.length > MAX_BATCH_ID_LENGTH
        ) {
            throw new Error(
                `Invalid batch id: use 1-${MAX_BATCH_ID_LENGTH} characters`,
            );
        }

        const maxsize = await this.getMaxSize(qname);

        if (Buffer.byteLength(message, "utf8") > maxsize) {
            throw new Error(`Message too large. Max size: ${maxsize}`);
        }

        const now = Date.now();
        const id = Bun.randomUUIDv7("hex", now);

        const storedMsg: StoredMessage = {
            attempt: 1,
            id,
            message,
            sent: now,
        };

        const messagesKey = this.getKey(qname, "messages");
        const encoded = this.encodeMessage(storedMsg);
        const batchKey = this.getKey(qname, `batch:${batchId}`);
        const batchMetaKey = this.getKey(qname, "batch-meta");

        const encodedMeta = this.encodeBatchMeta({
            attempt: 1,
            batchId,
            sent: now,
        });

        await this.script(
            SEND_BATCH_MESSAGE,
            [
                messagesKey,
                batchKey,
                batchMetaKey,
                this.getKey(qname, "pending-batches"),
            ],
            [id, encoded, batchId, encodedMeta],
        );

        return id;
    }

    private encodeMessage(msg: StoredMessage): string {
        return JSON.stringify({
            attempt: msg.attempt,
            id: msg.id,
            message: msg.message,
            sent: msg.sent,
        });
    }

    private decodeMessage(encoded: string): StoredMessage {
        const parsed = JSON.parse(encoded);
        return {
            attempt: parsed.attempt,
            id: parsed.id,
            message: parsed.message,
            sent: parsed.sent,
        };
    }

    private encodeBatchMeta(meta: StoredBatchMeta): string {
        return JSON.stringify(meta);
    }

    private decodeBatchMeta(encoded: string): StoredBatchMeta {
        return JSON.parse(encoded);
    }

    private async fetchMessages(
        qname: string,
        ids: string[],
    ): Promise<Message[]> {
        if (ids.length === 0) return [];

        const messagesKey = this.getKey(qname, "messages");
        const encoded = await this.redis.hmget(messagesKey, ...ids);

        const messages: Message[] = [];
        for (const encodedMsg of encoded) {
            if (encodedMsg) {
                const stored = this.decodeMessage(encodedMsg);
                messages.push({
                    attempt: stored.attempt,
                    id: stored.id,
                    message: stored.message,
                    sent: stored.sent,
                });
            }
        }

        return messages;
    }

    private async fetchBatchMessage(
        qname: string,
        batchId: string,
    ): Promise<BatchMessage | null> {
        const batchKey = this.getKey(qname, `batch:${batchId}`);
        const batchMetaKey = this.getKey(qname, "batch-meta");

        const [messageIds, metaEncoded] = await Promise.all([
            this.redis.send("SMEMBERS", [batchKey]),
            this.redis.hget(batchMetaKey, batchId),
        ]);

        if (!messageIds || (messageIds as string[]).length === 0) {
            return null;
        }

        // A batch can lose its metadata to a stop under an older version;
        // its messages still run, as a first attempt.
        const meta: StoredBatchMeta = metaEncoded
            ? this.decodeBatchMeta(metaEncoded)
            : { attempt: 1, batchId, sent: Date.now() };
        const messages = await this.fetchMessages(
            qname,
            messageIds as string[],
        );

        return {
            attempt: meta.attempt,
            batchId: meta.batchId,
            messages: messages.map(({ attempt, ...rest }) => rest),
            sent: meta.sent,
        };
    }

    /**
     * Manually deletes a message from the queue.
     * @param qname - The name of the queue.
     * @param id - The ID of the message to delete.
     * @returns `true` if the message was deleted, `false` otherwise.
     */
    async deleteMessage(qname: string, id: string): Promise<boolean> {
        this.assertQueueName(qname);
        const messagesKey = this.getKey(qname, "messages");
        const deleted = await this.redis.hdel(messagesKey, id);
        return deleted > 0;
    }

    /** Drops finished messages of a regular queue: bodies and claims. */
    private async ackMessages(qname: string, ids: string[]): Promise<void> {
        if (ids.length === 0) return;
        await this.script(
            ACK_MESSAGES,
            [this.getKey(qname, "messages"), this.getKey(qname, "processing")],
            ids,
        );
    }

    /**
     * Ends a batch run: removes the messages it received (`ids`) and its
     * claim. Messages sent during the run stay for the next pass.
     */
    private async finishBatch(
        qname: string,
        batchId: string,
        ids: string[],
    ): Promise<void> {
        const freshMeta = this.encodeBatchMeta({
            attempt: 1,
            batchId,
            sent: Date.now(),
        });
        await this.script(
            FINISH_BATCH,
            [
                this.getKey(qname, `batch:${batchId}`),
                this.getKey(qname, "messages"),
                this.getKey(qname, "batch-meta"),
                this.getKey(qname, "pending-batches"),
                this.getKey(qname, "processing-batches"),
            ],
            [batchId, freshMeta, ...ids],
        );
    }

    /**
     * Schedules a failed message again, or drops it once its retries are
     * spent. While closing it does nothing: the claim stays and a later
     * pass hands the message out again after the visibility timeout.
     */
    private async retryMessage(qname: string, id: string): Promise<void> {
        if (this.isClosing) return;

        const key = this.getKey(qname);
        const attrs = await this.redis.hgetall(key);
        const messagesKey = this.getKey(qname, "messages");
        const encoded = await this.redis.hget(messagesKey, id);

        if (!attrs || Object.keys(attrs).length === 0 || !encoded) {
            await this.ackMessages(qname, [id]);
            return;
        }

        const maxRetries = Number(attrs.maxRetries);
        const maxBackoffSeconds = Number(attrs.maxBackoffSeconds);

        const msg = this.decodeMessage(encoded);
        const { attempt } = msg;

        if (maxRetries === 0 || (maxRetries !== -1 && attempt > maxRetries)) {
            await this.ackMessages(qname, [id]);
            return;
        }

        const randomMs = Math.floor(Math.random() * 1000);
        const backoffSeconds = Math.min(
            2 ** attempt + randomMs / 1000,
            maxBackoffSeconds,
        );
        const backoffMs = backoffSeconds * 1000;

        msg.attempt += 1;

        await this.script(
            RETRY_MESSAGE,
            [
                messagesKey,
                this.getKey(qname, "processing"),
                this.getKey(qname, "delayed"),
            ],
            [id, this.encodeMessage(msg), Date.now() + backoffMs],
        );
    }

    /**
     * Puts a failed batch back as pending, or ends it once its retries are
     * spent. While closing it does nothing: the claim stays and a later
     * pass runs the batch again after the visibility timeout.
     */
    private async retryBatch(
        qname: string,
        batch: BatchMessage,
    ): Promise<void> {
        if (this.isClosing) return;

        const { batchId } = batch;
        const ids = batch.messages.map((m) => m.id);
        const attrs = await this.redis.hgetall(this.getKey(qname));

        if (!attrs || Object.keys(attrs).length === 0) {
            return;
        }

        const maxRetries = Number(attrs.maxRetries);
        const { attempt } = batch;

        if (maxRetries === 0 || (maxRetries !== -1 && attempt > maxRetries)) {
            await this.finishBatch(qname, batchId, ids);
            return;
        }

        const meta: StoredBatchMeta = {
            attempt: attempt + 1,
            batchId,
            sent: batch.sent,
        };

        await this.script(
            RETRY_BATCH,
            [
                this.getKey(qname, "batch-meta"),
                this.getKey(qname, "pending-batches"),
                this.getKey(qname, "processing-batches"),
            ],
            [batchId, this.encodeBatchMeta(meta)],
        );
    }

    /**
     * Moves due delayed messages onto the queue, at most once per
     * `PROMOTE_INTERVAL_MS` per queue in this process, however many loops
     * consume it. A message moves only when this call removed it from the
     * delayed set, so concurrent promoters never push it twice. Every
     * `RECLAIM_INTERVAL_MS` it also returns claims older than the
     * visibility timeout, whose worker stopped before finishing them.
     */
    private async processDelayedMessages(
        qname: string,
        visibilityTimeoutMs: number,
    ): Promise<void> {
        const now = Date.now();
        if (now - (this.lastPromoted.get(qname) ?? 0) < PROMOTE_INTERVAL_MS) {
            return;
        }
        this.lastPromoted.set(qname, now);

        const delayedKey = this.getKey(qname, "delayed");
        const queueKey = this.getKey(qname, "queue");

        if (now - (this.lastReclaimed.get(qname) ?? 0) >= RECLAIM_INTERVAL_MS) {
            this.lastReclaimed.set(qname, now);
            const reclaimed = Number(
                await this.script(
                    RECLAIM_MESSAGES,
                    [this.getKey(qname, "processing"), queueKey],
                    [now - visibilityTimeoutMs],
                ),
            );
            if (reclaimed > 0) this.wake(qname);
        }

        const ready = (await this.redis.send("ZRANGEBYSCORE", [
            delayedKey,
            "-inf",
            now.toString(),
        ])) as string[] | null;

        if (!ready || ready.length === 0) return;

        const removed = await Promise.all(
            ready.map((id) => this.redis.send("ZREM", [delayedKey, id])),
        );
        const moved = ready.filter((_, i) => Number(removed[i]) === 1);
        if (moved.length === 0) return;

        await this.redis.send("LPUSH", [queueKey, ...moved]);
        this.wake(qname);
    }

    /** Resolves every loop of `qname` currently sleeping in `idle()`. */
    private wake(qname: string): void {
        const waiters = this.idleWaiters.get(qname);
        if (!waiters) return;
        for (const resolve of waiters) resolve();
        waiters.clear();
    }

    /**
     * Sleeps `ms`, or less when a message for `qname` is sent or promoted in
     * this process, or the worker is stopped.
     */
    private idle(
        qname: string,
        ms: number,
        signal: AbortSignal,
    ): Promise<void> {
        return new Promise((resolve) => {
            let waiters = this.idleWaiters.get(qname);
            if (!waiters) {
                waiters = new Set();
                this.idleWaiters.set(qname, waiters);
            }
            const done = () => {
                clearTimeout(timer);
                signal.removeEventListener("abort", done);
                waiters.delete(done);
                resolve();
            };
            const timer = setTimeout(done, ms);
            signal.addEventListener("abort", done, { once: true });
            waiters.add(done);
        });
    }

    private async processBatches(
        qname: string,
        handler: (batch: BatchMessage) => Promise<{ success: boolean }>,
        silent: boolean,
        visibilityTimeoutMs: number,
    ): Promise<void> {
        if (this.isClosing) return;

        const pendingBatchesKey = this.getKey(qname, "pending-batches");
        const processingKey = this.getKey(qname, "processing-batches");

        await this.script(
            RECLAIM_BATCHES,
            [
                this.getKey(qname, "batch-meta"),
                pendingBatchesKey,
                processingKey,
            ],
            [Date.now() - visibilityTimeoutMs],
        );

        const batchIds = (await this.redis.send("SMEMBERS", [
            pendingBatchesKey,
        ])) as string[] | null;

        if (!batchIds || batchIds.length === 0) {
            return;
        }

        const batchPromises = batchIds.map(async (batchId) => {
            if (this.isClosing) return;

            // Only one run of a batch at a time, across every process.
            const claimed = Number(
                await this.script(
                    CLAIM_BATCH,
                    [pendingBatchesKey, processingKey],
                    [batchId, Date.now()],
                ),
            );
            if (claimed !== 1) return;

            const batchMessage = await this.fetchBatchMessage(qname, batchId);

            if (!batchMessage) {
                await this.finishBatch(qname, batchId, []);
                return;
            }

            try {
                const { success } = await handler(batchMessage);

                if (success) {
                    await this.finishBatch(
                        qname,
                        batchId,
                        batchMessage.messages.map((m) => m.id),
                    );
                } else {
                    await this.retryBatch(qname, batchMessage);
                }
            } catch (error) {
                if (!silent) {
                    console.error(
                        `Batch ${batchId} handler error:`,
                        (error as Error).message,
                    );
                }
                await this.retryBatch(qname, batchMessage);
            }
        });

        await Promise.all(batchPromises);
    }

    /**
     * Manually runs a single batch-processing pass for a batch queue,
     * without waiting for its cron schedule to fire. This is the same
     * logic `startWorker` invokes on each cron tick — grouping pending
     * batches, calling `handler` on each, and applying success/retry
     * bookkeeping — exposed directly so business logic (grouping, retry
     * counts) can be tested independently of real-clock timing. Use
     * `getNextBatchRun` separately to assert on the schedule itself.
     *
     * @param qname - The name of the batch queue.
     * @param handler - The function to process each pending batch.
     * @param options - `silent` and `visibilityTimeoutMs`, same as `startWorker`.
     */
    async processBatchesNow(
        qname: string,
        handler: (batch: BatchMessage) => Promise<{ success: boolean }>,
        options: WorkerOptions = {},
    ): Promise<void> {
        this.assertQueueName(qname);
        if (!this.isBatchQueue(qname)) {
            throw new Error(
                "processBatchesNow is only valid for batch queues (qname must end with ':batch')",
            );
        }

        const {
            silent = false,
            visibilityTimeoutMs = DEFAULT_VISIBILITY_TIMEOUT_MS,
        } = options;
        await this.processBatches(qname, handler, silent, visibilityTimeoutMs);
    }

    /**
     * Starts a worker to process messages from a queue.
     * @param qname - The name of the queue.
     * @param handler - The function to process messages.
     * @param options - Options for the worker.
     * @returns `true` if the worker spawned, `false` if it already exists.
     */
    async startWorker<QueueName extends `${string}:batch` | (string & {})>(
        qname: QueueName,
        handler: (
            received: QueueName extends `${string}:batch`
                ? BatchMessage
                : Message,
        ) => Promise<{ success: boolean }>,
        options: WorkerOptions & { concurrency?: number } = {},
    ): Promise<boolean> {
        const {
            concurrency = 1,
            silent = false,
            visibilityTimeoutMs = DEFAULT_VISIBILITY_TIMEOUT_MS,
        } = options;

        this.assertQueueName(qname);
        if (!Number.isFinite(visibilityTimeoutMs) || visibilityTimeoutMs <= 0) {
            throw new Error(
                "Invalid visibility timeout: use a positive number of milliseconds",
            );
        }
        if (this.workers.has(qname) || this.batchJobs.has(qname)) {
            return false;
        }

        const isBatch = this.isBatchQueue(qname);

        if (isBatch) {
            const key = this.getKey(qname);
            const attrs = await this.redis.hgetall(key);

            if (!attrs || Object.keys(attrs).length === 0) {
                throw new Error("Queue not found");
            }

            const every = Number(attrs.every || 60);
            const cronExpr = this.buildCronExpression(every);

            // Native Bun.cron: schedule expression + handler. No `interval`/
            // `startAt` options exist on the real API — the cron expression
            // itself encodes the cadence.
            const job = Bun.cron(cronExpr, async () => {
                if (this.isClosing) return;
                try {
                    await this.processBatches(
                        qname,
                        handler as (
                            received: BatchMessage,
                        ) => Promise<{ success: boolean }>,
                        silent,
                        visibilityTimeoutMs,
                    );
                } catch (error) {
                    if (!silent && !this.isClosing) {
                        console.error(
                            "Batch processing error:",
                            (error as Error).message,
                        );
                    }
                }
            });

            this.batchJobs.set(qname, job);
        } else {
            const controller = new AbortController();
            this.workers.set(qname, controller);

            const workers = Array.from({ length: concurrency }, (_, i) =>
                this.runWorker(
                    qname,
                    handler as (
                        received: Message,
                    ) => Promise<{ success: boolean }>,
                    controller.signal,
                    i,
                    silent,
                    visibilityTimeoutMs,
                ),
            );

            await Promise.all(workers);
        }
        return true;
    }

    private async runWorker(
        qname: string,
        handler: (received: Message) => Promise<{ success: boolean }>,
        signal: AbortSignal,
        workerId: number,
        silent: boolean,
        visibilityTimeoutMs: number,
    ): Promise<void> {
        const queueKey = this.getKey(qname, "queue");
        const processingKey = this.getKey(qname, "processing");
        const BATCH_SIZE = 50;
        // Empty polls back off from MIN to MAX_IDLE_MS, so an idle queue
        // costs about one poll a second instead of twenty.
        let idleMs = MIN_IDLE_MS;

        while (!signal.aborted) {
            try {
                await this.processDelayedMessages(qname, visibilityTimeoutMs);

                const ids = (await this.script(
                    CLAIM_MESSAGES,
                    [queueKey, processingKey],
                    [BATCH_SIZE, Date.now()],
                )) as string[] | null;

                if (ids && ids.length > 0) {
                    idleMs = MIN_IDLE_MS;
                    const messages = await this.fetchMessages(qname, ids);

                    // Ids whose body is gone have nothing to run; release them.
                    const found = new Set(messages.map((m) => m.id));
                    const succeeded = ids.filter((id) => !found.has(id));
                    const processingPromises = messages.map((received) =>
                        handler(received)
                            .then(async ({ success }) => {
                                if (success) {
                                    succeeded.push(received.id);
                                } else {
                                    await this.retryMessage(qname, received.id);
                                }
                            })
                            .catch(async (error) => {
                                if (!silent) {
                                    console.error(
                                        `Worker ${workerId} handler error:`,
                                        (error as Error).message,
                                    );
                                }
                                await this.retryMessage(qname, received.id);
                            }),
                    );
                    await Promise.all(processingPromises);

                    // One script for the whole batch instead of one per message.
                    await this.ackMessages(qname, succeeded);
                } else {
                    await this.idle(qname, idleMs, signal);
                    idleMs = Math.min(idleMs * 2, MAX_IDLE_MS);
                }
            } catch (error) {
                if (!signal.aborted) {
                    if (!silent) {
                        console.error(
                            `Worker ${workerId} error:`,
                            (error as Error).message,
                        );
                    }
                    await this.idle(qname, MAX_IDLE_MS, signal);
                }
            }
        }
    }

    /**
     * Stops a specific worker.
     * @param qname - The name of the queue for which to stop the worker.
     */
    stopWorker(qname: string): void {
        const controller = this.workers.get(qname);
        if (controller) {
            controller.abort();
            this.workers.delete(qname);
        }

        const job = this.batchJobs.get(qname);
        if (job) {
            job.stop();
            this.batchJobs.delete(qname);
        }
    }

    /**
     * Closes all workers and the Redis connection gracefully.
     */
    async close(): Promise<void> {
        this.isClosing = true;

        for (const qname of this.workers.keys()) {
            const controller = this.workers.get(qname);
            if (controller) {
                controller.abort();
            }
        }
        this.workers.clear();

        for (const qname of this.batchJobs.keys()) {
            const job = this.batchJobs.get(qname);
            if (job) {
                job.stop();
            }
        }
        this.batchJobs.clear();

        await Bun.sleep(100);

        this.redis.close();
    }
}
