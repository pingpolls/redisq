import { afterAll, describe, expect, test } from "bun:test";
import type { BatchMessage } from "./app";
import { RedisQ } from "./app";

const redisConfig = {
    host: process.env.REDIS_HOST || "127.0.0.1",
    namespace: "redisq-testing",
    port: process.env.REDIS_PORT || "6379",
};

const workerConfig = {
    silent: true,
};

const rawRedis = () =>
    new Bun.RedisClient(`redis://${redisConfig.host}:${redisConfig.port}`);

const key = (qname: string, suffix: string) =>
    `${redisConfig.namespace}:${qname}:${suffix}`;

async function waitFor(check: () => Promise<boolean>, timeoutMs = 5_000) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline && !(await check())) await Bun.sleep(50);
}

/** What a batch queue still holds for `batchId` after its runs. */
async function batchLeftovers(
    redis: Bun.RedisClient,
    qname: string,
    batchId: string,
) {
    return {
        members: Number(
            await redis.send("SCARD", [key(qname, `batch:${batchId}`)]),
        ),
        messages: Number(await redis.hlen(key(qname, "messages"))),
        meta: Boolean(await redis.hexists(key(qname, "batch-meta"), batchId)),
        pending: Number(
            await redis.send("SCARD", [key(qname, "pending-batches")]),
        ),
        processing: Number(
            await redis.send("ZCARD", [key(qname, "processing-batches")]),
        ),
    };
}

describe("RedisQ Tests", () => {
    test("1. Can send and receive single message", async () => {
        const queue = new RedisQ(redisConfig);

        await queue.deleteQueue("test-basic");
        await queue.createQueue({ qname: "test-basic" });

        const message = JSON.stringify({ id: 1, name: "John Doe" });
        let receivedCount = 0;

        const id = await queue.sendMessage({
            message,
            qname: "test-basic",
        });

        await new Promise<void>((resolve) => {
            queue.startWorker(
                "test-basic",
                async (received) => {
                    expect(received.message).toEqual(message);
                    expect(received.attempt).toBe(1);
                    expect(received.id).toEqual(id);
                    receivedCount++;
                    resolve();
                    return { success: true };
                },
                workerConfig,
            );
        });

        expect(receivedCount).toBe(1);

        await queue.close();
    });

    test("2. Can send and receive delayed message", async () => {
        const queue = new RedisQ(redisConfig);

        await queue.deleteQueue("test-delayed");
        await queue.createQueue({ qname: "test-delayed" });

        const message = "Delayed message";
        const delayMs = 2000;
        let receivedCount = 0;

        const sentAt = Date.now();
        const id = await queue.sendMessage({
            delay: delayMs,
            message,
            qname: "test-delayed",
        });

        await new Promise<void>((resolve) => {
            queue.startWorker(
                "test-delayed",
                async (received) => {
                    const receivedAt = Date.now();
                    const actualDelay = receivedAt - sentAt;

                    expect(received.message).toEqual(message);
                    expect(received.id).toEqual(id);
                    expect(received.attempt).toBe(1);

                    /**
                     * Check that message was delayed by at least the specified delay
                     * Allow 100ms margin for processing time
                     */
                    expect(actualDelay).toBeGreaterThanOrEqual(delayMs - 100);

                    receivedCount++;
                    resolve();
                    return { success: true };
                },
                workerConfig,
            );
        });

        expect(receivedCount).toBe(1);

        await queue.close();
    });

    test("3. Can retry send and receive single message", async () => {
        const queue = new RedisQ(redisConfig);

        await queue.deleteQueue("test-retry");
        await queue.createQueue({
            maxBackoffSeconds: 1,
            maxRetries: 3,
            qname: "test-retry",
        });

        const message = "Retry me!";
        let attemptCount = 0;

        await queue.sendMessage({
            message,
            qname: "test-retry",
        });

        await new Promise<void>((resolve) => {
            queue.startWorker(
                "test-retry",
                async (received) => {
                    attemptCount++;
                    expect(received.attempt).toBe(attemptCount);
                    expect(received.message).toBe(message);

                    /**
                     * Fail first 2 attempts, succeed on 3rd
                     */
                    if (received.attempt < 3) {
                        return { success: false };
                    }

                    resolve();
                    return { success: true };
                },
                workerConfig,
            );
        });

        expect(attemptCount).toBe(3);

        await queue.close();
    });

    test("4. Can retry send and receive delayed message", async () => {
        const queue = new RedisQ(redisConfig);

        await queue.deleteQueue("test-delayed-retry");
        await queue.createQueue({
            maxBackoffSeconds: 1,
            maxRetries: 2,
            qname: "test-delayed-retry",
        });

        const message = "Delayed retry message";
        const delayMs = 1000;
        let attemptCount = 0;

        const sentAt = Date.now();
        await queue.sendMessage({
            delay: delayMs,
            message,
            qname: "test-delayed-retry",
        });

        await new Promise<void>((resolve) => {
            queue.startWorker(
                "test-delayed-retry",
                async (received) => {
                    attemptCount++;
                    expect(received.attempt).toBe(attemptCount);
                    expect(received.message).toBe(message);

                    /**
                     * First attempt should be delayed by initial delay
                     */
                    if (attemptCount === 1) {
                        const actualDelay = Date.now() - sentAt;
                        expect(actualDelay).toBeGreaterThanOrEqual(
                            delayMs - 100,
                        );
                    }

                    /**
                     * Fail first attempt, succeed on 2nd
                     */
                    if (received.attempt < 2) {
                        return { success: false };
                    }

                    resolve();
                    return { success: true };
                },
                workerConfig,
            );
        });

        expect(attemptCount).toBe(2);

        await queue.close();
    });

    test("5. Can send and receive batched messages (multiple batches in same period)", async () => {
        const queue = new RedisQ(redisConfig);

        /**
         * Create batch queue with a 1-hour interval. We never wait for this
         * to actually fire — see `processBatchesNow` below — so the value
         * itself doesn't affect test runtime. `getNextBatchRun` lets us
         * sanity-check the schedule Bun.cron would compute without waiting
         * on it.
         */
        await queue.deleteQueue("spreadsheet-queue:batch");
        await queue.createQueue({
            every: 60,
            maxRetries: 0,
            qname: "spreadsheet-queue:batch",
        });

        const runAt = new Date();
        const nextRun = await queue.getNextBatchRun(
            "spreadsheet-queue:batch",
            runAt,
        );
        expect(nextRun).not.toBeNull();
        const deltaMs = (nextRun as Date).getTime() - runAt.getTime();
        expect(deltaMs).toBeGreaterThan(0);
        expect(deltaMs).toBeLessThanOrEqual(60 * 60 * 1000);

        /**
         * Simulate the scenario:
         * - 10 messages sent at different timestamps
         * - 6 messages with batchId "batch-001"
         * - 4 messages with batchId "batch-002"
         * - All should be processed in the SAME batch pass
         */
        const batch001Messages: string[] = [];
        const batch002Messages: string[] = [];

        const processedBatches = new Set<string>();
        let batch001Processed = false;
        let batch002Processed = false;

        /**
         * Send 6 messages to batch-001
         */
        for (let i = 1; i <= 6; i++) {
            const message = `Spreadsheet row ${i} for batch-001`;
            await queue.sendBatchMessage({
                batchId: "batch-001",
                message,
                qname: "spreadsheet-queue:batch",
            });
            batch001Messages.push(message);
        }

        /**
         * Send 4 messages to batch-002
         */
        for (let i = 1; i <= 4; i++) {
            const message = `Spreadsheet row ${i} for batch-002`;
            await queue.sendBatchMessage({
                batchId: "batch-002",
                message,
                qname: "spreadsheet-queue:batch",
            });
            batch002Messages.push(message);
        }

        /**
         * Trigger a single batch-processing pass directly, instead of
         * starting a worker and waiting for the real cron schedule to fire.
         * Both batches are pending, so one pass should process both.
         */
        await queue.processBatchesNow(
            "spreadsheet-queue:batch",
            async (received) => {
                processedBatches.add(received.batchId);

                if (received.batchId === "batch-001") {
                    expect(received.messages.length).toBe(6);
                    expect(received.attempt).toBe(1);

                    received.messages.forEach((msg, idx) => {
                        expect(msg.message).toBe(
                            batch001Messages.at(idx) ?? "",
                        );
                    });

                    batch001Processed = true;
                } else if (received.batchId === "batch-002") {
                    expect(received.messages.length).toBe(4);
                    expect(received.attempt).toBe(1);

                    received.messages.forEach((msg, idx) => {
                        expect(msg.message).toBe(
                            batch002Messages.at(idx) ?? "",
                        );
                    });

                    batch002Processed = true;
                }

                return { success: true };
            },
            workerConfig,
        );

        /**
         * Assert both batches were processed
         */
        expect(processedBatches.size).toBe(2);
        expect(batch001Processed).toBe(true);
        expect(batch002Processed).toBe(true);

        await queue.close();
    });

    test("6. Can send and receive batched messages with selective retry", async () => {
        const queue = new RedisQ(redisConfig);

        /**
         * Create batch queue with retry enabled. We drive retries by
         * calling `processBatchesNow` repeatedly ourselves (each call is a
         * standalone pass, same as one real cron fire) instead of waiting
         * for the actual schedule.
         */
        await queue.deleteQueue("retry-test:batch");
        await queue.createQueue({
            every: 60,
            maxBackoffSeconds: 1,
            maxRetries: 3,
            qname: "retry-test:batch",
        });

        const processedBatches: Array<{
            batchId: string;
            attempt: number;
            success: boolean;
        }> = [];

        /**
         * Create 3 different batches
         */
        for (let i = 1; i <= 3; i++) {
            await queue.sendBatchMessage({
                batchId: `batch-00${i}`,
                message: `Message ${i}`,
                qname: "retry-test:batch",
            });
        }

        const handler = async (received: BatchMessage) => {
            processedBatches.push({
                attempt: received.attempt,
                batchId: received.batchId,
                success: false,
            });

            /**
             * Simulate batch-001 failing on first 2 attempts
             * batch-002 and batch-003 always succeed
             */
            if (received.batchId === "batch-001") {
                if (received.attempt < 3) {
                    const lastBatch = processedBatches.at(-1);
                    if (lastBatch) {
                        lastBatch.success = false;
                    }
                    return { success: false };
                }

                expect(received.attempt).toBe(3);
                const lastBatch = processedBatches.at(-1);
                if (lastBatch) {
                    lastBatch.success = true;
                }
            } else {
                expect(received.attempt).toBe(1);
                const lastBatch = processedBatches.at(-1);
                if (lastBatch) {
                    lastBatch.success = true;
                }
            }

            return { success: true };
        };

        /**
         * Run 3 passes: batch-001 needs 3 attempts to succeed, so 3 calls
         * to processBatchesNow covers it. batch-002/003 succeed on their
         * first pass and are removed from pending-batches, so later passes
         * are no-ops for them.
         */
        for (let pass = 0; pass < 3; pass++) {
            await queue.processBatchesNow(
                "retry-test:batch",
                handler,
                workerConfig,
            );
        }

        /**
         * Verify total handler invocations
         */
        expect(processedBatches.length).toBe(5);

        /**
         * Verify batch-001 retry behavior
         */
        const batch001Attempts = processedBatches.filter(
            (b) => b.batchId === "batch-001",
        );
        expect(batch001Attempts.length).toBe(3);

        const batch001Attempt1 = batch001Attempts.at(0);
        expect(batch001Attempt1?.attempt).toBe(1);
        expect(batch001Attempt1?.success).toBe(false);

        const batch001Attempt2 = batch001Attempts.at(1);
        expect(batch001Attempt2?.attempt).toBe(2);
        expect(batch001Attempt2?.success).toBe(false);

        const batch001Attempt3 = batch001Attempts.at(2);
        expect(batch001Attempt3?.attempt).toBe(3);
        expect(batch001Attempt3?.success).toBe(true);

        /**
         * Verify batch-002 succeeded on first attempt
         */
        const batch002Attempts = processedBatches.filter(
            (b) => b.batchId === "batch-002",
        );
        expect(batch002Attempts.length).toBe(1);

        const batch002Attempt1 = batch002Attempts.at(0);
        expect(batch002Attempt1?.attempt).toBe(1);
        expect(batch002Attempt1?.success).toBe(true);

        /**
         * Verify batch-003 succeeded on first attempt
         */
        const batch003Attempts = processedBatches.filter(
            (b) => b.batchId === "batch-003",
        );
        expect(batch003Attempts.length).toBe(1);

        const batch003Attempt1 = batch003Attempts.at(0);
        expect(batch003Attempt1?.attempt).toBe(1);
        expect(batch003Attempt1?.success).toBe(true);

        /**
         * Verify independence: batch-002 and batch-003 were not affected by batch-001 failures
         */
        const successfulBatches = processedBatches.filter(
            (b) => b.success && b.attempt === 1,
        );
        expect(successfulBatches.length).toBe(2); // batch-002 and batch-003

        await queue.close();
    });

    test("7. Can handle high volume and concurrency", async () => {
        const totalMessages = 10_000;

        const queue = new RedisQ(redisConfig);

        await queue.deleteQueue("test-concurrency");
        await queue.createQueue({ qname: "test-concurrency" });

        const processedIds: string[] = [];

        Array.from({ length: totalMessages }, async (_, i) => {
            await queue.sendMessage({
                message: JSON.stringify({
                    id: `${i}`,
                    name: `John Doe ${i}`,
                }),
                qname: "test-concurrency",
            });
        });

        let receivedCount = 0;

        await new Promise<void>((resolve) => {
            queue.startWorker(
                "test-concurrency",
                async (received) => {
                    receivedCount++;
                    processedIds.push(JSON.parse(received.message).id);
                    if (receivedCount === totalMessages) {
                        resolve();
                    }
                    return { success: true };
                },
                workerConfig,
            );
        });

        for (let i = 0; i < totalMessages; i++) {
            expect(processedIds[i]).toBe(`${i}`);
        }

        expect(receivedCount).toBe(totalMessages);

        await queue.close();
    });

    test("8. Batch cron scheduling: next run stays within the configured interval", async () => {
        const queue = new RedisQ(redisConfig);

        /**
         * `every` is in minutes and gets converted internally to a native
         * Bun.cron expression (see RedisQ#buildCronExpression):
         *   60   -> "0 * * * *"     (hourly)
         *   360  -> "0 *\/6 * * *"   (every 6 hours)
         *   720  -> "0 *\/12 * * *"  (every 12 hours)
         *   1440 -> "0 0 * * *"     (daily)
         *
         * Because these fire on fixed wall-clock boundaries rather than
         * "creation time + interval", we can't assert nextRun === runAt +
         * interval exactly. What IS guaranteed: nextRun is strictly after
         * runAt, and never more than one full interval away — since every
         * divisor here (1, 6, 12, 24) evenly divides its field's range.
         */
        const cases: Array<{ qname: string; every: number; label: string }> = [
            { every: 60, label: "1 hour", qname: "cron-check-1h:batch" },
            { every: 360, label: "6 hours", qname: "cron-check-6h:batch" },
            { every: 720, label: "12 hours", qname: "cron-check-12h:batch" },
            { every: 1440, label: "1 day", qname: "cron-check-1d:batch" },
        ];

        for (const { qname, every, label } of cases) {
            await queue.deleteQueue(qname);
            await queue.createQueue({
                every,
                qname: qname as `${string}:batch`,
            });

            const runAt = new Date();
            const nextRun = await queue.getNextBatchRun(qname, runAt);

            expect(nextRun).not.toBeNull();

            const intervalMs = every * 60 * 1000;
            const deltaMs = (nextRun as Date).getTime() - runAt.getTime();

            expect(
                deltaMs,
                `${label}: next run should be after runAt`,
            ).toBeGreaterThan(0);
            expect(
                deltaMs,
                `${label}: next run should be within one interval of runAt`,
            ).toBeLessThanOrEqual(intervalMs);
        }

        await queue.close();
    });

    test("9. deleteQueue removes only its own queue, not queues sharing its prefix", async () => {
        const queue = new RedisQ(redisConfig);
        const names = ["del-scope", "del-scope-other", "del-scope:batch"];

        for (const qname of names) {
            await queue.deleteQueue(qname);
        }
        await queue.createQueue({ qname: "del-scope" });
        await queue.createQueue({ qname: "del-scope-other" });
        await queue.createQueue({ every: 60, qname: "del-scope:batch" });

        await queue.sendMessage({ message: "a", qname: "del-scope" });
        await queue.sendMessage({ message: "b", qname: "del-scope-other" });
        await queue.sendBatchMessage({
            batchId: "b1",
            message: "c",
            qname: "del-scope:batch",
        });

        expect(await queue.deleteQueue("del-scope")).toBe(true);
        expect(await queue.getQueue("del-scope")).toBeNull();
        expect((await queue.getQueue("del-scope-other"))?.msgs).toBe(1);
        expect((await queue.getQueue("del-scope:batch"))?.isBatch).toBe(true);

        let batches = 0;
        await queue.processBatchesNow(
            "del-scope:batch",
            async (batch) => {
                batches++;
                expect(batch.messages.map((m) => m.message)).toEqual(["c"]);
                return { success: true };
            },
            { silent: true },
        );
        expect(batches).toBe(1);

        // A batch queue's per-batch keys go with it.
        await queue.sendBatchMessage({
            batchId: "b2",
            message: "d",
            qname: "del-scope:batch",
        });
        expect(await queue.deleteQueue("del-scope:batch")).toBe(true);
        const redis = new Bun.RedisClient(
            `redis://${redisConfig.host}:${redisConfig.port}`,
        );
        const [, leftover] = (await redis.scan(
            "0",
            "MATCH",
            `${redisConfig.namespace}:del-scope:batch*`,
            "COUNT",
            1000,
        )) as [string, string[]];
        redis.close();
        expect(leftover).toEqual([]);
        expect(await queue.deleteQueue("del-scope:batch")).toBe(false);

        await queue.deleteQueue("del-scope-other");
        await queue.close();
    });

    test("10. Rejects queue names and namespaces that are not plain key segments", async () => {
        expect(() => new RedisQ({ ...redisConfig, namespace: "ns*" })).toThrow(
            "Invalid namespace",
        );
        expect(() => new RedisQ({ ...redisConfig, namespace: "a b" })).toThrow(
            "Invalid namespace",
        );

        const queue = new RedisQ(redisConfig);
        for (const qname of ["*", "test-*", "a?b", "[ab]", "a b", ""]) {
            await expect(queue.deleteQueue(qname)).rejects.toThrow(
                "Invalid queue name",
            );
            await expect(queue.getQueue(qname)).rejects.toThrow(
                "Invalid queue name",
            );
            await expect(
                queue.sendMessage({ message: "x", qname }),
            ).rejects.toThrow("Invalid queue name");
            await expect(queue.deleteMessage(qname, "id")).rejects.toThrow(
                "Invalid queue name",
            );
            await expect(
                queue.startWorker(qname, async () => ({ success: true })),
            ).rejects.toThrow("Invalid queue name");
        }
        await expect(
            queue.sendBatchMessage({
                batchId: "b",
                message: "x",
                qname: "*:batch",
            }),
        ).rejects.toThrow("Invalid queue name");
        await expect(
            queue.processBatchesNow("*:batch", async () => ({
                success: true,
            })),
        ).rejects.toThrow("Invalid queue name");
        await expect(queue.getNextBatchRun("*:batch")).rejects.toThrow(
            "Invalid queue name",
        );
        await queue.close();
    });

    test("11. Enforces maxsize in UTF-8 bytes and bounds batch ids", async () => {
        const queue = new RedisQ(redisConfig);

        await queue.deleteQueue("size-limit");
        await queue.deleteQueue("size-limit:batch");
        await queue.createQueue({ maxsize: 10, qname: "size-limit" });
        await queue.createQueue({ maxsize: 10, qname: "size-limit:batch" });

        // "é" is 2 bytes: 5 of them fit in 10 bytes, 6 do not.
        await queue.sendMessage({ message: "ééééé", qname: "size-limit" });
        await expect(
            queue.sendMessage({ message: "éééééé", qname: "size-limit" }),
        ).rejects.toThrow("Message too large");
        await expect(
            queue.sendBatchMessage({
                batchId: "b",
                message: "éééééé",
                qname: "size-limit:batch",
            }),
        ).rejects.toThrow("Message too large");

        for (const batchId of ["", "x".repeat(257)]) {
            await expect(
                queue.sendBatchMessage({
                    batchId,
                    message: "ok",
                    qname: "size-limit:batch",
                }),
            ).rejects.toThrow("Invalid batch id");
        }
        await queue.sendBatchMessage({
            batchId: "x".repeat(256),
            message: "ok",
            qname: "size-limit:batch",
        });

        await queue.deleteQueue("size-limit");
        await queue.deleteQueue("size-limit:batch");
        await queue.close();
    });

    test("12. Rejects fractional batch intervals and lists queues", async () => {
        const queue = new RedisQ(redisConfig);

        await queue.deleteQueue("fraction:batch");
        await expect(
            queue.createQueue({ every: 7.5, qname: "fraction:batch" }),
        ).rejects.toThrow("Invalid batch interval");

        await queue.deleteQueue("listed");
        await queue.deleteQueue("listed:batch");
        await queue.createQueue({ qname: "listed" });
        await queue.createQueue({ qname: "listed:batch" });
        const listed = await queue.listQueues();
        expect(listed).toContain("listed");
        expect(listed).toContain("listed:batch");
        expect(listed).not.toContain("listed:messages");

        await queue.deleteQueue("listed");
        await queue.deleteQueue("listed:batch");
        await queue.close();
    });

    test("13. Does not keep the connection URL, which holds the password, on the instance", () => {
        const queue = new RedisQ({ ...redisConfig, password: "s3cret-pw" });
        expect(Bun.inspect(queue)).not.toContain("s3cret-pw");
        void queue.close();
    });

    test("14. An idle worker polls Redis a few times a second, not twenty", async () => {
        const redis = new Bun.RedisClient(
            `redis://${redisConfig.host}:${redisConfig.port}`,
        );
        const queue = new RedisQ({ ...redisConfig, redis });
        await queue.deleteQueue("test-idle");
        await queue.createQueue({ qname: "test-idle" });

        let commands = 0;
        const send = redis.send.bind(redis);
        const rpop = redis.rpop.bind(redis);
        redis.send = ((...args: Parameters<typeof send>) => {
            commands++;
            return send(...args);
        }) as typeof redis.send;
        redis.rpop = ((...args: Parameters<typeof rpop>) => {
            commands++;
            return rpop(...args);
        }) as typeof redis.rpop;

        queue.startWorker("test-idle", async () => ({ success: true }), {
            concurrency: 4,
            ...workerConfig,
        });
        await Bun.sleep(1500);
        const warm = commands;
        await Bun.sleep(2000);
        const idle = commands - warm;

        // Four loops at the old 50ms sleep made ~320 commands in 2s.
        expect(idle).toBeLessThan(40);
        await queue.close();
    });

    test("15. A message sent by the same process wakes an idle worker at once", async () => {
        const queue = new RedisQ(redisConfig);
        await queue.deleteQueue("test-wake");
        await queue.createQueue({ qname: "test-wake" });

        let receivedAt = 0;
        queue.startWorker(
            "test-wake",
            async () => {
                receivedAt = Date.now();
                return { success: true };
            },
            workerConfig,
        );
        // Let the loop back off to its longest wait.
        await Bun.sleep(2500);

        const sentAt = Date.now();
        await queue.sendMessage({ message: "hi", qname: "test-wake" });
        while (receivedAt === 0) await Bun.sleep(10);

        expect(receivedAt - sentAt).toBeLessThan(300);
        await queue.close();
    });

    test("16. Two processes promoting the same delayed message deliver it once", async () => {
        const a = new RedisQ(redisConfig);
        const b = new RedisQ(redisConfig);
        await a.deleteQueue("test-promote");
        await a.createQueue({ qname: "test-promote" });

        for (let i = 0; i < 20; i++) {
            await a.sendMessage({
                delay: 200,
                message: String(i),
                qname: "test-promote",
            });
        }

        const seen: string[] = [];
        const handler = async (received: { message: string }) => {
            seen.push(received.message);
            return { success: true };
        };
        a.startWorker("test-promote", handler, {
            concurrency: 2,
            ...workerConfig,
        });
        b.startWorker("test-promote", handler, {
            concurrency: 2,
            ...workerConfig,
        });

        const deadline = Date.now() + 5000;
        while (seen.length < 20 && Date.now() < deadline) await Bun.sleep(50);
        await Bun.sleep(500);

        expect(seen.length).toBe(20);
        expect(new Set(seen).size).toBe(20);
        await Promise.all([a.close(), b.close()]);
    });

    test("17. Starting a batch worker twice keeps one schedule", async () => {
        const queue = new RedisQ(redisConfig);
        await queue.deleteQueue("test-twice:batch");
        await queue.createQueue({ every: 1, qname: "test-twice:batch" });

        const handler = async () => ({ success: true });
        expect(
            await queue.startWorker("test-twice:batch", handler, workerConfig),
        ).toBe(true);
        expect(
            await queue.startWorker("test-twice:batch", handler, workerConfig),
        ).toBe(false);
        await queue.close();
    });
    test("18. A batch left unfinished by a stopped run drains on its next message", async () => {
        const queue = new RedisQ(redisConfig);
        const redis = rawRedis();
        const qname = "test-stuck:batch";
        await queue.deleteQueue(qname);
        await queue.createQueue({ every: 1, maxRetries: -1, qname });

        // Before 1.4.0 a run that stopped midway left the batch's metadata
        // behind without a pending entry, and later sends never re-queued it.
        await queue.sendBatchMessage({ batchId: "tick", message: "a", qname });
        await redis.srem(key(qname, "pending-batches"), "tick");
        await queue.sendBatchMessage({ batchId: "tick", message: "b", qname });

        const received: string[] = [];
        await queue.processBatchesNow(
            qname,
            async (batch) => {
                received.push(...batch.messages.map((m) => m.message));
                return { success: true };
            },
            workerConfig,
        );

        expect(received.sort()).toEqual(["a", "b"]);
        expect(await batchLeftovers(redis, qname, "tick")).toEqual({
            members: 0,
            messages: 0,
            meta: false,
            pending: 0,
            processing: 0,
        });
        redis.close();
        await queue.close();
    });

    test("19. A stranded batch with no new messages runs on the next pass", async () => {
        const queue = new RedisQ(redisConfig);
        const redis = rawRedis();
        const qname = "test-stranded:batch";
        await queue.deleteQueue(qname);
        await queue.createQueue({ every: 1, qname });

        await queue.sendBatchMessage({ batchId: "b1", message: "x", qname });
        await redis.srem(key(qname, "pending-batches"), "b1");

        let runs = 0;
        await queue.processBatchesNow(
            qname,
            async () => {
                runs++;
                return { success: true };
            },
            workerConfig,
        );

        expect(runs).toBe(1);
        expect((await batchLeftovers(redis, qname, "b1")).messages).toBe(0);
        redis.close();
        await queue.close();
    });

    test("20. Messages sent while their batch runs are kept for the next run", async () => {
        const queue = new RedisQ(redisConfig);
        const redis = rawRedis();
        const qname = "test-during:batch";
        await queue.deleteQueue(qname);
        await queue.createQueue({ every: 1, qname });

        await queue.sendBatchMessage({ batchId: "b", message: "first", qname });

        const runs: string[][] = [];
        const handler = async (batch: BatchMessage) => {
            runs.push(batch.messages.map((m) => m.message));
            if (runs.length === 1) {
                await queue.sendBatchMessage({
                    batchId: "b",
                    message: "second",
                    qname,
                });
                // A second pass while the first still runs leaves it alone.
                await queue.processBatchesNow(qname, handler, workerConfig);
            }
            return { success: true };
        };

        await queue.processBatchesNow(qname, handler, workerConfig);
        expect(runs).toEqual([["first"]]);

        await queue.processBatchesNow(qname, handler, workerConfig);
        expect(runs).toEqual([["first"], ["second"]]);
        expect(await batchLeftovers(redis, qname, "b")).toEqual({
            members: 0,
            messages: 0,
            meta: false,
            pending: 0,
            processing: 0,
        });
        redis.close();
        await queue.close();
    });

    test("21. A batch claimed by a run that never finished runs again after the visibility timeout", async () => {
        const queue = new RedisQ(redisConfig);
        const redis = rawRedis();
        const qname = "test-claimed:batch";
        await queue.deleteQueue(qname);
        await queue.createQueue({ every: 1, qname });

        await queue.sendBatchMessage({ batchId: "b", message: "x", qname });
        await redis.srem(key(qname, "pending-batches"), "b");
        await redis.send("ZADD", [
            key(qname, "processing-batches"),
            String(Date.now() - 5_000),
            "b",
        ]);

        let runs = 0;
        const handler = async () => {
            runs++;
            return { success: true };
        };

        await queue.processBatchesNow(qname, handler, {
            ...workerConfig,
            visibilityTimeoutMs: 60_000,
        });
        expect(runs).toBe(0);

        await queue.processBatchesNow(qname, handler, {
            ...workerConfig,
            visibilityTimeoutMs: 1_000,
        });
        expect(runs).toBe(1);
        expect((await batchLeftovers(redis, qname, "b")).processing).toBe(0);
        redis.close();
        await queue.close();
    });

    test("22. A message whose worker stopped midway is delivered again and leaves no body", async () => {
        const queue = new RedisQ(redisConfig);
        const redis = rawRedis();
        const qname = "test-reclaim";
        await queue.deleteQueue(qname);
        await queue.createQueue({ qname });

        const id = await queue.sendMessage({ message: "m", qname });
        // What a worker that stopped mid-handler leaves: popped and claimed.
        await redis.send("RPOP", [key(qname, "queue")]);
        await redis.send("ZADD", [
            key(qname, "processing"),
            String(Date.now() - 5_000),
            id,
        ]);

        const delivered = await new Promise<string>((resolve) => {
            queue.startWorker(
                qname,
                async (received) => {
                    resolve(received.id);
                    return { success: true };
                },
                { ...workerConfig, visibilityTimeoutMs: 1_000 },
            );
        });
        expect(delivered).toBe(id);

        await waitFor(
            async () => Number(await redis.hlen(key(qname, "messages"))) === 0,
        );
        expect(Number(await redis.hlen(key(qname, "messages")))).toBe(0);
        expect(
            Number(await redis.send("ZCARD", [key(qname, "processing")])),
        ).toBe(0);
        redis.close();
        await queue.close();
    });

    test("23. A message that spends its retries, and an id with no body, leave nothing behind", async () => {
        const queue = new RedisQ(redisConfig);
        const redis = rawRedis();
        const qname = "test-exhaust";
        await queue.deleteQueue(qname);
        await queue.createQueue({ maxBackoffSeconds: 0, maxRetries: 1, qname });

        await redis.send("LPUSH", [key(qname, "queue"), "no-body"]);
        await queue.sendMessage({ message: "fails", qname });

        let attempts = 0;
        queue.startWorker(
            qname,
            async () => {
                attempts++;
                return { success: false };
            },
            workerConfig,
        );

        await waitFor(
            async () =>
                attempts >= 2 &&
                Number(await redis.hlen(key(qname, "messages"))) === 0 &&
                Number(
                    await redis.send("ZCARD", [key(qname, "processing")]),
                ) === 0,
        );
        expect(attempts).toBe(2);
        expect(Number(await redis.hlen(key(qname, "messages")))).toBe(0);
        expect(
            Number(await redis.send("ZCARD", [key(qname, "processing")])),
        ).toBe(0);
        expect(Number(await redis.send("ZCARD", [key(qname, "delayed")]))).toBe(
            0,
        );
        redis.close();
        await queue.close();
    });
});

afterAll(async () => {
    const redis = new Bun.RedisClient(
        `redis://${redisConfig.host}:${redisConfig.port}`,
    );
    let cursor = "0";
    const pattern = `${redisConfig.namespace}:*`;

    do {
        const result = await redis.scan(cursor, "MATCH", pattern);
        const [nextCursor, keys] = result as [string, string[]];

        cursor = nextCursor;

        if (keys.length > 0) {
            await redis.del(...keys);
        }
    } while (cursor !== "0");

    redis.close();
});
