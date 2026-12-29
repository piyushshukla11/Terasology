// Copyright 2021 The Terasology Foundation
// SPDX-License-Identifier: Apache-2.0

package org.terasology.engine.world.chunks.pipeline;

import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.joml.Vector3i;
import org.joml.Vector3ic;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.terasology.engine.TerasologyTestingEnvironment;
import org.terasology.engine.registry.CoreRegistry;
import org.terasology.engine.world.block.BlockManager;
import org.terasology.engine.world.block.internal.BlockManagerImpl;
import org.terasology.engine.world.block.tiles.NullWorldAtlas;
import org.terasology.engine.world.chunks.Chunk;
import org.terasology.engine.world.chunks.blockdata.ExtraBlockDataManager;
import org.terasology.engine.world.chunks.internal.ChunkImpl;
import org.terasology.engine.world.chunks.pipeline.stages.ChunkTaskProvider;
import org.terasology.gestalt.assets.management.AssetManager;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@TestInstance(TestInstance.Lifecycle.PER_METHOD)
@Tag("TteTest")
class ChunkProcessingPipelineTest extends TerasologyTestingEnvironment {

    private final BlockManager blockManager = new BlockManagerImpl(new NullWorldAtlas(),
            CoreRegistry.get(AssetManager.class));
    private final ExtraBlockDataManager extraDataManager = new ExtraBlockDataManager();
    private ChunkProcessingPipeline pipeline;

    @Test
    void simpleProcessingSuccess() throws ExecutionException, InterruptedException, TimeoutException {
        pipeline = new ChunkProcessingPipeline(0, (p) -> null, (o1, o2) -> 0);

        Vector3i chunkPos = new Vector3i(0, 0, 0);
        Chunk chunk = createChunkAt(chunkPos);

        pipeline.addStage(ChunkTaskProvider.create("dummy task", (c) -> c));

        Future<Chunk> chunkFuture = pipeline.invokeGeneratorTask(new Vector3i(0, 0, 0), () -> chunk);
        Chunk chunkAfterProcessing = chunkFuture.get(1, TimeUnit.SECONDS);

        Assertions.assertEquals(chunkAfterProcessing.getPosition(), chunk.getPosition(),
                "Chunk after processing must have equals position, probably pipeline lost you chunk");
    }

    @Test
    void simpleStopProcessingSuccess() {
        pipeline = new ChunkProcessingPipeline(0, (p) -> null, (o1, o2) -> 0);

        Vector3i position = new Vector3i(0, 0, 0);
        Chunk chunk = createChunkAt(position);


        pipeline.addStage(ChunkTaskProvider.create("dummy long executing task", (c) -> {
            try {
                Thread.sleep(1_000);
            } catch (InterruptedException e) {
            }
            return c;
        }));

        Future<Chunk> chunkFuture = pipeline.invokeGeneratorTask(position, () -> chunk);
        pipeline.stopProcessingAt(position);
        Assertions.assertThrows(
                CancellationException.class,
                () -> chunkFuture.get(1, TimeUnit.SECONDS),
                "chunkFuture must be cancelled, when processing stopped"
        );
    }

    /**
     * Imagine that we have task, which requires neighbors with same Z level. neighbors chunk already in chunk cache.
     */
    @Test
    void multiRequirementsChunksExistsSuccess() throws ExecutionException, InterruptedException, TimeoutException {
        Vector3i positionToGenerate = new Vector3i(0, 0, 0);
        Map<Vector3ic, Chunk> chunkCache =
                getNearChunkPositions(positionToGenerate)
                        .stream()
                        .filter((p) -> !p.equals(positionToGenerate)) //remove central chunk.
                        .map(this::createChunkAt)
                        .collect(Collectors.toMap(
                                ChunkImpl::getPosition,
                                Function.identity()
                        ));

        pipeline = new ChunkProcessingPipeline(0, chunkCache::get, (o1, o2) -> 0);
        pipeline.addStage(ChunkTaskProvider.createMulti(
                "flat merging task",
                (chunks) -> chunks.stream()
                        .filter((c) -> c.getPosition().equals(positionToGenerate))
                        .findFirst() // return central chunk.
                        .get(),
                this::getNearChunkPositions));

        Chunk chunk = createChunkAt(positionToGenerate);
        Future<Chunk> chunkFuture = pipeline.invokeGeneratorTask(new Vector3i(0, 0, 0), () -> chunk);
        Chunk chunkAfterProcessing = chunkFuture.get(1, TimeUnit.SECONDS);

        Assertions.assertEquals(chunkAfterProcessing.getPosition(), chunk.getPosition(),
                "Chunk after processing must have equals position, probably pipeline lost you chunk");
    }

    /**
     * Imagine that we have task, which requires neighbors with same Z level. neighbor will generated.
     */
    @Test
    void multiRequirementsChunksWillGeneratedSuccess() throws ExecutionException, InterruptedException,
            TimeoutException {
        Vector3i positionToGenerate = new Vector3i(0, 0, 0);
        Map<Vector3ic, Chunk> chunkToGenerate =
                getNearChunkPositions(positionToGenerate)
                        .stream()
                        .filter((p) -> !p.equals(positionToGenerate)) //remove central chunk.
                        .map(this::createChunkAt)
                        .collect(Collectors.toMap(
                                ChunkImpl::getPosition,
                                Function.identity()
                        ));

        pipeline = new ChunkProcessingPipeline(0, (p) -> null, (o1, o2) -> 0);
        pipeline.addStage(ChunkTaskProvider.createMulti(
                "flat merging task",
                (chunks) -> chunks.stream()
                        .filter((c) -> c.getPosition().equals(positionToGenerate)).findFirst() // return central chunk.
                        .get(),
                this::getNearChunkPositions));

        Chunk chunk = createChunkAt(positionToGenerate);
        Future<Chunk> chunkFuture = pipeline.invokeGeneratorTask(new Vector3i(0, 0, 0), () -> chunk);

        Thread.sleep(1_000); // sleep 1 second. and check future.
        Assertions.assertFalse(chunkFuture.isDone(), "Chunk must be not generated, because ChunkTask have not exists " +
                "neighbors in requirements");

        chunkToGenerate.forEach((position, neighborChunk) -> pipeline.invokeGeneratorTask(position,
                () -> neighborChunk));

        Chunk chunkAfterProcessing = chunkFuture.get(1, TimeUnit.SECONDS);

        Assertions.assertEquals(chunkAfterProcessing.getPosition(), chunk.getPosition(),
                "Chunk after processing must have equals position, probably pipeline lost you chunk");
    }

    @Test
    void emulateEntityMoving() throws InterruptedException {
        final AtomicReference<Vector3ic> position = new AtomicReference<>();
        Map<Vector3ic, Future<Chunk>> futures = Maps.newHashMap();
        Map<Vector3ic, Chunk> chunkCache = Maps.newConcurrentMap();
        pipeline = new ChunkProcessingPipeline(0, chunkCache::get, (o1, o2) -> {
            if (position.get() != null) {
                Vector3ic entityPos = position.get();
                return (int) (entityPos.distance(((PositionFuture<?>) o1).getPosition())
                            - entityPos.distance(((PositionFuture<?>) o2).getPosition()));
            }
            return 0;
        });
        pipeline.addStage(ChunkTaskProvider.createMulti(
                "flat merging task",
                (chunks) -> chunks.stream()
                        .sorted((o1, o2) -> {
                            Function<Chunk, Vector3ic> pos = Chunk::getPosition;
                            return Comparator.comparing(pos.andThen(Vector3ic::x))
                                    .thenComparing(pos.andThen(Vector3ic::y))
                                    .thenComparing(pos.andThen(Vector3ic::z))
                                    .compare(o1, o2);
                        }).toArray(Chunk[]::new)[5],
                this::getNearChunkPositions));
        pipeline.addStage(ChunkTaskProvider.create("finish chunk", (c) -> {
            c.markReady();
            chunkCache.put(c.getPosition(), c);
        }));


        Set<Vector3ic> relativeRegion = Collections.emptySet();
        for (int i = 0; i < 10; i++) {
            position.set(new Vector3i(i, 0, 0));
            Set<Vector3ic> newRegion = Sets.newHashSet(getNearChunkPositions(position.get(), 10));
            Sets.difference(newRegion, relativeRegion).forEach(// load new chunks.
                    (pos) -> {
                        Future<Chunk> future = pipeline.invokeGeneratorTask(new Vector3i(pos),
                                () -> createChunkAt(pos));
                        futures.put(pos, future);
                    }
            );

            Sets.difference(relativeRegion, newRegion).forEach(// remove old chunks
                    (pos) -> {
                        chunkCache.remove(pos);
                        if (pipeline.isPositionProcessing(pos)) {
                            pipeline.stopProcessingAt(new Vector3i(pos));
                        }
                    }
            );
            relativeRegion = newRegion;

            Assertions.assertTrue(Sets.difference(chunkCache.keySet(), relativeRegion).isEmpty(), "We must haven't " +
                    "chunks not related to relativeRegion");
            Assertions.assertTrue(Sets.difference(Sets.newHashSet(pipeline.getProcessingPosition()), relativeRegion).isEmpty(),
                    "We must haven't chunks in processing not related to relativeRegion");

            Stream<Future<Chunk>> relativeFutures = relativeRegion.stream().map(futures::get);
            Assertions.assertTrue(
                    relativeFutures.noneMatch(Future::isCancelled),
                    "Relative futures must be not cancelled");

            Stream<Future<Chunk>> nonRelativeFutures =
                    Sets.difference(futures.keySet(), relativeRegion).stream().map(futures::get);
            Assertions.assertTrue(
                    nonRelativeFutures.allMatch((f) -> f.isCancelled() || f.isDone()),
                    "Non relative futures must be cancelled or done");

            Thread.sleep(new Random().nextInt(500)); //think time
        }
    }

    /**
     * Only {@link ChunkProcessingPipeline#shutdown()} is meant to stop the reactor. An interrupt from anywhere else
     * must not end chunk processing for the rest of the pipeline's life.
     */
    @Test
    void strayInterruptDoesNotStopProcessing() throws ExecutionException, InterruptedException, TimeoutException {
        Thread reactor = createPipelineAndFindReactor();
        pipeline.addStage(ChunkTaskProvider.create("dummy task", (c) -> c));

        reactor.interrupt();

        Chunk chunk = createChunkAt(new Vector3i(0, 0, 0));
        Future<Chunk> chunkFuture = pipeline.invokeGeneratorTask(new Vector3i(0, 0, 0), () -> chunk);
        Chunk chunkAfterProcessing = chunkFuture.get(2, TimeUnit.SECONDS);

        Assertions.assertEquals(chunk.getPosition(), chunkAfterProcessing.getPosition(),
                "A chunk submitted after a stray interrupt must still be processed");
    }

    @Test
    void shutdownStopsReactor() throws InterruptedException {
        Thread reactor = createPipelineAndFindReactor();

        pipeline.shutdown();
        reactor.join(2_000);

        Assertions.assertFalse(reactor.isAlive(), "The reactor thread must exit on shutdown");
    }

    /**
     * The reactor is private to the pipeline, so it is identified as the one reactor thread that did not exist before
     * the pipeline was constructed. Other pipelines in this JVM have reactors with the same name.
     */
    private Thread createPipelineAndFindReactor() {
        Set<Thread> before = reactorThreads();
        pipeline = new ChunkProcessingPipeline(0, (p) -> null, (o1, o2) -> 0);
        return Iterables.getOnlyElement(Sets.difference(reactorThreads(), before));
    }

    private static Set<Thread> reactorThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter((t) -> "Chunk-Processing-Reactor".equals(t.getName()))
                .collect(Collectors.toSet());
    }

    @Test
    void testLivePriorityPipelineDispatchOnCenterMovement() throws InterruptedException {
        AtomicReference<Vector3ic> center = new AtomicReference<>(new Vector3i(0, 0, 0));
        assertNearestToMovedCenterRunsFirst(center, new ScorerComparator(center::get));
    }

    @Test
    void testLivePriorityPipelineDispatchOnCenterMovementWithPlainComparator() throws InterruptedException {
        AtomicReference<Vector3ic> center = new AtomicReference<>(new Vector3i(0, 0, 0));
        assertNearestToMovedCenterRunsFirst(center, (f1, f2) -> {
            PositionFuture<?> p1 = (PositionFuture<?>) f1;
            PositionFuture<?> p2 = (PositionFuture<?>) f2;
            int d1 = (int) p1.getPosition().gridDistance(center.get());
            int d2 = (int) p2.getPosition().gridDistance(center.get());
            return Integer.compare(d1, d2);
        });
    }

    private void assertNearestToMovedCenterRunsFirst(AtomicReference<Vector3ic> center, Comparator<Future<Chunk>> comparator)
            throws InterruptedException {
        // 1 worker thread
        pipeline = new ChunkProcessingPipeline(1, (p) -> null, comparator);
        pipeline.addStage(ChunkTaskProvider.create("pass-through", (c) -> c));

        CountDownLatch workerBlocker = new CountDownLatch(1);
        CountDownLatch workerStarted = new CountDownLatch(1);

        // First task occupies the single worker thread
        Vector3i blockingPos = new Vector3i(999, 999, 999);
        pipeline.invokeGeneratorTask(blockingPos, () -> {
            workerStarted.countDown();
            try {
                workerBlocker.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
            }
            return createChunkAt(blockingPos);
        });

        assertTrue(workerStarted.await(5, TimeUnit.SECONDS), "Worker thread should start executing blocking task");

        // Now queue tasks while worker is occupied and center is at (0, 0, 0)
        // posNear is dist 1 from (0,0,0)
        Vector3i posNearInitial = new Vector3i(1, 0, 0);
        // posFar is dist 50 from (0,0,0)
        Vector3i posFarInitial = new Vector3i(50, 0, 0);

        List<Vector3ic> pickupOrder = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch nextPicked = new CountDownLatch(1);

        pipeline.invokeGeneratorTask(posFarInitial, () -> {
            pickupOrder.add(posFarInitial);
            nextPicked.countDown();
            return createChunkAt(posFarInitial);
        });

        pipeline.invokeGeneratorTask(posNearInitial, () -> {
            pickupOrder.add(posNearInitial);
            nextPicked.countDown();
            return createChunkAt(posNearInitial);
        });

        // Center moves to (50, 0, 0).
        // Now posFarInitial (50, 0, 0) is distance 0 (closest), and posNearInitial is distance 49!
        center.set(new Vector3i(50, 0, 0));

        // Release the worker
        workerBlocker.countDown();

        assertTrue(nextPicked.await(5, TimeUnit.SECONDS), "Next task should be picked up");

        assertEquals(posFarInitial, pickupOrder.get(0),
                "The first task dispatched after moving center must be posFarInitial (nearest to new center)");
    }

    @Test
    void testCancelRemovesTaskFromQueue() throws InterruptedException {
        pipeline = new ChunkProcessingPipeline(1, (p) -> null, (f1, f2) -> 0);
        pipeline.addStage(ChunkTaskProvider.create("pass-through", (c) -> c));

        CountDownLatch workerRelease = occupyWorker(new Vector3i(999, 999, 999));

        Vector3i queuedPos = new Vector3i(1, 0, 0);
        Future<Chunk> queuedFuture = pipeline.invokeGeneratorTask(queuedPos, () -> createChunkAt(queuedPos));
        assertTrue(pipeline.isPositionProcessing(queuedPos), "Position should be processing");
        assertEquals(1, pipeline.getQueuedTaskCount(), "The task should be waiting for the busy worker");

        pipeline.stopProcessingAt(queuedPos);

        assertFalse(pipeline.isPositionProcessing(queuedPos), "Position should no longer be processing");
        assertTrue(queuedFuture.isCancelled(), "Future must be cancelled");
        assertEquals(0, pipeline.getQueuedTaskCount(), "A cancelled task must not stay in the queue");

        workerRelease.countDown();
    }

    /**
     * A cancelled task is still delivered to the reactor. If its position was requested again in the meantime, that late
     * delivery must not touch the new request, or cancelling the new request would leave its task in the queue.
     */
    @Test
    void testCancelRemovesTaskFromQueueWhenPositionWasRequestedAgain() throws InterruptedException {
        CountDownLatch reactorRelease = new CountDownLatch(1);
        Thread reactor = createPipelineAndOccupyReactor(reactorRelease);
        CountDownLatch workerRelease = occupyWorker(new Vector3i(999, 999, 999));

        // Leave and come back while the reactor is busy, so it sees the cancelled task after the new request exists.
        Vector3i pos = new Vector3i(1, 0, 0);
        pipeline.invokeGeneratorTask(pos, () -> createChunkAt(pos));
        pipeline.stopProcessingAt(pos);
        pipeline.invokeGeneratorTask(pos, () -> createChunkAt(pos));

        reactorRelease.countDown();
        awaitIdle(reactor);

        pipeline.stopProcessingAt(pos);
        assertEquals(0, pipeline.getQueuedTaskCount(), "The second request's task must be removed as well");

        workerRelease.countDown();
    }

    /**
     * Same as above, but the first task had already finished, so cancelling it had no effect. Its chunk belongs to the
     * stopped request and must not become the result of the new one.
     */
    @Test
    void testFinishedTaskOfStoppedRequestIsNotUsedForNewRequest()
            throws InterruptedException, ExecutionException, TimeoutException {
        CountDownLatch reactorRelease = new CountDownLatch(1);
        Thread reactor = createPipelineAndOccupyReactor(reactorRelease);

        Vector3i pos = new Vector3i(1, 0, 0);
        pipeline.invokeGeneratorTask(pos, () -> createChunkAt(pos));
        // The single worker only starts this once it has completed and delivered the task above.
        CountDownLatch workerRelease = occupyWorker(new Vector3i(999, 999, 999));

        pipeline.stopProcessingAt(pos);
        Chunk newChunk = createChunkAt(pos);
        Future<Chunk> newRequest = pipeline.invokeGeneratorTask(pos, () -> newChunk);

        reactorRelease.countDown();
        awaitIdle(reactor);
        workerRelease.countDown();

        assertSame(newChunk, newRequest.get(5, TimeUnit.SECONDS), "The new request must get its own chunk");
    }

    /**
     * Stops a request while its task is on the way into the queue. The task must not run afterwards.
     */
    @Test
    void testStopWhileTaskIsBeingQueued() throws InterruptedException, ExecutionException, TimeoutException {
        CountDownLatch scanStarted = new CountDownLatch(1);
        CountDownLatch scanRelease = new CountDownLatch(1);
        AtomicBoolean holdScan = new AtomicBoolean();
        // The queue is locked while a worker compares its tasks, so this holds up everyone adding a task.
        pipeline = new ChunkProcessingPipeline(1, (p) -> null, (f1, f2) -> {
            if (holdScan.get()) {
                scanStarted.countDown();
                awaitUninterrupted(scanRelease);
            }
            return 0;
        });
        pipeline.addStage(ChunkTaskProvider.create("pass-through", (c) -> c));

        CountDownLatch workerRelease = occupyWorker(new Vector3i(999, 999, 999));
        for (int i = 10; i < 12; i++) {
            Vector3i queuedPos = new Vector3i(i, 0, 0);
            pipeline.invokeGeneratorTask(queuedPos, () -> createChunkAt(queuedPos));
        }
        holdScan.set(true);
        workerRelease.countDown();
        assertTrue(scanStarted.await(5, TimeUnit.SECONDS), "Worker should be choosing its next task");

        Vector3i pos = new Vector3i(1, 0, 0);
        AtomicBoolean generated = new AtomicBoolean();
        Thread requester = new Thread(() -> pipeline.invokeGeneratorTask(pos, () -> {
            generated.set(true);
            return createChunkAt(pos);
        }));
        requester.start();
        awaitState(requester, Thread.State.WAITING);
        Thread stopper = new Thread(() -> pipeline.stopProcessingAt(pos));
        stopper.start();
        awaitState(stopper, Thread.State.WAITING, Thread.State.TERMINATED);

        holdScan.set(false);
        scanRelease.countDown();
        requester.join(5_000);
        stopper.join(5_000);

        // Queued last, so the stopped task would run before this one.
        Vector3i lastPos = new Vector3i(2, 0, 0);
        pipeline.invokeGeneratorTask(lastPos, () -> createChunkAt(lastPos)).get(5, TimeUnit.SECONDS);
        assertFalse(generated.get(), "A stopped request must not generate its chunk");
        assertFalse(pipeline.isPositionProcessing(pos), "Position should no longer be processing");
    }

    /**
     * Stops a request between two of its stages, when it has no task that could be cancelled. The task that the reactor
     * is about to submit must not stay in the queue.
     */
    @Test
    void testStopWhileReactorPreparesNextTask() throws InterruptedException {
        CountDownLatch reactorBusy = new CountDownLatch(1);
        CountDownLatch reactorRelease = new CountDownLatch(1);
        Set<Thread> reactorsBefore = reactorThreads();
        pipeline = new ChunkProcessingPipeline(1, (p) -> {
            reactorBusy.countDown();
            awaitUninterrupted(reactorRelease);
            return createChunkAt(p);
        }, (f1, f2) -> 0);
        Thread reactor = Iterables.getOnlyElement(Sets.difference(reactorThreads(), reactorsBefore));
        pipeline.addStage(ChunkTaskProvider.createMulti("needs chunk", (chunks) -> chunks.iterator().next(),
                (pos) -> Lists.newArrayList(new Vector3i(pos))));

        Vector3i pos = new Vector3i(1, 0, 0);
        pipeline.invokeGeneratorTask(pos, () -> createChunkAt(pos));
        assertTrue(reactorBusy.await(5, TimeUnit.SECONDS), "Reactor should be preparing the next task");
        CountDownLatch workerRelease = occupyWorker(new Vector3i(999, 999, 999));

        pipeline.stopProcessingAt(pos);
        reactorRelease.countDown();
        awaitIdle(reactor);

        assertEquals(0, pipeline.getQueuedTaskCount(), "The task of a stopped request must not stay in the queue");
        workerRelease.countDown();
    }

    /**
     * Creates a pipeline with one worker, whose reactor is held until the latch is released.
     *
     * @return the reactor thread
     */
    private Thread createPipelineAndOccupyReactor(CountDownLatch reactorRelease) throws InterruptedException {
        CountDownLatch reactorBusy = new CountDownLatch(1);
        Set<Thread> reactorsBefore = reactorThreads();
        // The pipeline looks up required chunks on the reactor thread, so this holds the reactor.
        pipeline = new ChunkProcessingPipeline(1, (p) -> {
            reactorBusy.countDown();
            awaitUninterrupted(reactorRelease);
            return null;
        }, (f1, f2) -> 0);
        Thread reactor = Iterables.getOnlyElement(Sets.difference(reactorThreads(), reactorsBefore));
        // The first position waits for a neighbor that never comes, so it adds nothing to the queue. Others need only
        // themselves.
        Vector3i firstPos = new Vector3i(500, 0, 0);
        pipeline.addStage(ChunkTaskProvider.createMulti("needs chunk", (chunks) -> chunks.iterator().next(),
                (pos) -> Lists.newArrayList(new Vector3i(pos).add(pos.equals(firstPos) ? 1 : 0, 0, 0))));

        pipeline.invokeGeneratorTask(firstPos, () -> createChunkAt(firstPos));
        assertTrue(reactorBusy.await(5, TimeUnit.SECONDS), "Reactor should be looking up a required chunk");
        return reactor;
    }

    /**
     * The reactor is in a timed wait once it has nothing left to handle.
     */
    private static void awaitIdle(Thread reactor) throws InterruptedException {
        awaitState(reactor, Thread.State.TIMED_WAITING);
    }

    private static void awaitState(Thread thread, Thread.State... states) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!Set.of(states).contains(thread.getState())) {
            assertTrue(System.nanoTime() < deadlineNanos, "Timed out waiting for " + thread.getName());
            Thread.sleep(5);
        }
    }

    private static void awaitUninterrupted(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException ignored) {
        }
    }

    /**
     * Keeps the single worker thread busy, so that everything submitted afterwards stays queued.
     *
     * @return count this down to release the worker
     */
    private CountDownLatch occupyWorker(Vector3ic position) throws InterruptedException {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        pipeline.invokeGeneratorTask(position, () -> {
            started.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
            }
            return createChunkAt(position);
        });
        assertTrue(started.await(5, TimeUnit.SECONDS), "Worker thread should start the blocking task");
        return release;
    }

    @Test
    void testStageCompletionPriorityWithinEqualDistance() throws InterruptedException, ExecutionException, TimeoutException {
        assertLaterStageRunsFirstAtEqualPriority(new ScorerComparator(new Vector3i(0, 0, 0)));
    }

    @Test
    void testStageCompletionPriorityWithPlainComparator() throws InterruptedException, ExecutionException, TimeoutException {
        assertLaterStageRunsFirstAtEqualPriority((f1, f2) -> 0);
    }

    private void assertLaterStageRunsFirstAtEqualPriority(Comparator<Future<Chunk>> comparator)
            throws InterruptedException, ExecutionException, TimeoutException {
        List<String> executionOrder = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch stageADone = new CountDownLatch(1);

        pipeline = new ChunkProcessingPipeline(1, (p) -> null, comparator);
        pipeline.addStage(ChunkTaskProvider.create("post-gen", chunk -> {
            executionOrder.add(chunk.getPosition().toString() + ":post-gen");
            if (chunk.getPosition().equals(5, 0, 0)) {
                stageADone.countDown();
            }
            return chunk;
        }));

        Vector3i posA = new Vector3i(5, 0, 0);
        Vector3i posB = new Vector3i(-5, 0, 0);
        Vector3i posC = new Vector3i(0, 5, 0);

        CountDownLatch aRelease = new CountDownLatch(1);
        CountDownLatch aStarted = new CountDownLatch(1);
        CountDownLatch bStarted = new CountDownLatch(1);
        CountDownLatch bRelease = new CountDownLatch(1);

        // Submit A (dist 5); blocks worker until B and C are queued
        Future<Chunk> futA = pipeline.invokeGeneratorTask(posA, () -> {
            aStarted.countDown();
            try {
                aRelease.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
            }
            executionOrder.add(posA + ":gen");
            return createChunkAt(posA);
        });
        assertTrue(aStarted.await(5, TimeUnit.SECONDS));

        // Submit B and C while A is running (both also dist 5)
        Future<Chunk> futB = pipeline.invokeGeneratorTask(posB, () -> {
            bStarted.countDown();
            try {
                bRelease.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
            }
            executionOrder.add(posB + ":gen");
            return createChunkAt(posB);
        });
        Future<Chunk> futC = pipeline.invokeGeneratorTask(posC, () -> {
            executionOrder.add(posC + ":gen");
            return createChunkAt(posC);
        });

        // Release A so A:gen finishes; single worker then picks B:gen and blocks
        aRelease.countDown();
        assertTrue(bStarted.await(5, TimeUnit.SECONDS));

        // Two schedules are valid, so wait for either one before releasing B:
        //  - the reactor enqueues A:post-gen after the worker picked B:gen: C:gen + A:post-gen = 2 queued
        //  - the reactor enqueues A:post-gen before the worker picks: A:post-gen (higher stage priority) already ran
        //    and only C:gen is left, so stageADone is already counted down
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (stageADone.getCount() > 0 && pipeline.getQueuedTaskCount() < 2) {
            if (System.nanoTime() >= deadlineNanos) {
                org.junit.jupiter.api.Assertions.fail(
                        "Timed out waiting for A:post-gen to be queued while B blocks the worker (queued="
                                + pipeline.getQueuedTaskCount() + ")");
            }
            Thread.sleep(5);
        }
        bRelease.countDown();

        assertTrue(stageADone.await(5, TimeUnit.SECONDS));
        futA.get(5, TimeUnit.SECONDS);
        futB.get(5, TimeUnit.SECONDS);
        futC.get(5, TimeUnit.SECONDS);

        int idxAPost = executionOrder.indexOf(posA + ":post-gen");
        int idxCGen = executionOrder.indexOf(posC + ":gen");
        assertTrue(idxAPost >= 0 && idxCGen >= 0, "Both A:post-gen and C:gen must have executed");
        assertTrue(idxAPost < idxCGen,
                "Post-gen stage of A must run before unstarted generator C at equal distance: " + executionOrder);
    }

    @Test
    void testMaxDistanceDoesNotOverflowEncodedScore() throws InterruptedException, ExecutionException, TimeoutException {
        Vector3i nearPos = new Vector3i(5, 0, 0);
        Vector3i maxDistPos = new Vector3i(9999, 0, 0);
        OverflowTestComparator comparator = new OverflowTestComparator(maxDistPos);

        pipeline = new ChunkProcessingPipeline(1, (p) -> null, comparator);
        pipeline.addStage(ChunkTaskProvider.create("pass-through", c -> c));

        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch blockerRelease = new CountDownLatch(1);
        Vector3i blockerPos = new Vector3i(0, 0, 0);
        Future<Chunk> blocker = pipeline.invokeGeneratorTask(blockerPos, () -> {
            blockerStarted.countDown();
            try {
                blockerRelease.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
            }
            return createChunkAt(blockerPos);
        });
        assertTrue(blockerStarted.await(5, TimeUnit.SECONDS));

        List<Vector3ic> pickupOrder = Collections.synchronizedList(new ArrayList<>());
        // Queue Integer.MAX_VALUE distance task BEFORE nearPos task
        Future<Chunk> futMax = pipeline.invokeGeneratorTask(maxDistPos, () -> {
            pickupOrder.add(maxDistPos);
            return createChunkAt(maxDistPos);
        });
        Future<Chunk> futNear = pipeline.invokeGeneratorTask(nearPos, () -> {
            pickupOrder.add(nearPos);
            return createChunkAt(nearPos);
        });

        blockerRelease.countDown();
        blocker.get(5, TimeUnit.SECONDS);
        futNear.get(5, TimeUnit.SECONDS);
        futMax.get(5, TimeUnit.SECONDS);

        assertEquals(List.of(nearPos, maxDistPos), pickupOrder,
                "Integer.MAX_VALUE score must clamp without overflowing negative ahead of nearby tasks");
    }

    /**
     * The stage penalty only has 16 levels. More stages than that must still all run, in order.
     */
    @Test
    void testMoreStagesThanPenaltyLevelsAllRun() throws InterruptedException, ExecutionException, TimeoutException {
        pipeline = new ChunkProcessingPipeline(1, (p) -> null, new ScorerComparator(new Vector3i(0, 0, 0)));
        List<Integer> expected = new ArrayList<>();
        List<Integer> executed = Collections.synchronizedList(new ArrayList<>());
        for (int i = 0; i < 20; i++) {
            int stage = i;
            expected.add(stage);
            pipeline.addStage(ChunkTaskProvider.create("stage-" + stage, (Chunk c) -> {
                executed.add(stage);
                return c;
            }));
        }

        Vector3i pos = new Vector3i(1, 0, 0);
        pipeline.invokeGeneratorTask(pos, () -> createChunkAt(pos)).get(5, TimeUnit.SECONDS);

        assertEquals(expected, executed);
    }

    @AfterEach
    void cleanup() {
        if (pipeline != null) {
            pipeline.shutdown();
        }
    }

    private List<Vector3ic> getNearChunkPositions(Vector3ic p) {
        return getNearChunkPositions(p, 1);
    }

    private List<Vector3ic> getNearChunkPositions(Vector3ic p, int distance) {
        List<Vector3ic> requirements = Lists.newArrayListWithCapacity((distance + distance + 1) * (distance + distance + 1));
        for (int x = -distance; x <= distance; x++) {
            for (int y = -distance; y <= distance; y++) {
                requirements.add(new Vector3i(p.x() + x, p.y() + y, p.z()));
            }
        }
        return requirements;
    }

    private ChunkImpl createChunkAt(Vector3ic chunkPos) {
        return new ChunkImpl(chunkPos, blockManager, extraDataManager);
    }

    private static final class ScorerComparator implements Comparator<Future<Chunk>>, TaskDistanceScorer {
        private final Supplier<Vector3ic> origin;

        private ScorerComparator(Vector3ic origin) {
            this(() -> origin);
        }

        private ScorerComparator(Supplier<Vector3ic> origin) {
            this.origin = origin;
        }

        @Override
        public int getDistance(Vector3ic position) {
            return (int) position.gridDistance(origin.get());
        }

        @Override
        public TaskDistanceScorer snapshot() {
            Vector3ic snapshotOrigin = origin.get();
            return (position) -> (int) position.gridDistance(snapshotOrigin);
        }

        @Override
        public int compare(Future<Chunk> o1, Future<Chunk> o2) {
            return Integer.compare(
                    getDistance(((PositionFuture<?>) o1).getPosition()),
                    getDistance(((PositionFuture<?>) o2).getPosition()));
        }
    }

    private static final class OverflowTestComparator implements Comparator<Future<Chunk>>, TaskDistanceScorer {
        private final Vector3ic maxPos;

        private OverflowTestComparator(Vector3ic maxPos) {
            this.maxPos = maxPos;
        }

        @Override
        public int getDistance(Vector3ic position) {
            return position.equals(maxPos) ? Integer.MAX_VALUE : (int) position.gridDistance(new Vector3i(0, 0, 0));
        }

        @Override
        public int compare(Future<Chunk> o1, Future<Chunk> o2) {
            return Integer.compare(
                    getDistance(((PositionFuture<?>) o1).getPosition()),
                    getDistance(((PositionFuture<?>) o2).getPosition()));
        }
    }
}
