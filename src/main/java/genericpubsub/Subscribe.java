package genericpubsub;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.Status;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import com.google.protobuf.ByteString;
import com.salesforce.eventbus.protobuf.*;
import io.grpc.stub.StreamObserver;
import service.DatabaseService;
import service.KafkaService;
import service.SalesforceService;
import utility.CommonContext;
import utility.ExampleConfigurations;
import utility.Utility;

/**
 * A single-topic subscriber that consumes events using Event Bus API Subscribe RPC. The example demonstrates how to:
 * - implement a long-lived subscription to a single topic
 * - a basic flow control strategy
 * - a basic retry strategy.
 */
public class Subscribe extends CommonContext {

    public static int BATCH_SIZE;
    public static int MAX_RETRIES = 3;
    public static String ERROR_REPLAY_ID_VALIDATION_FAILED = "fetch.replayid.validation.failed";
    public static String ERROR_REPLAY_ID_INVALID = "fetch.replayid.corrupted";
    public static String ERROR_SERVICE_UNAVAILABLE = "service.unavailable";
    public static int SERVICE_UNAVAILABLE_WAIT_BEFORE_RETRY_SECONDS = 5;
    public static ExampleConfigurations exampleConfigurations;
    public static AtomicBoolean isActive = new AtomicBoolean(false);
    public static AtomicInteger retriesLeft = new AtomicInteger(MAX_RETRIES);
    private StreamObserver<FetchRequest> serverStream;
    private Map<String, Schema> schemaCache = new ConcurrentHashMap<>();
    private AtomicInteger receivedEvents = new AtomicInteger(0);
    private final StreamObserver<FetchResponse> responseStreamObserver;
    private final ReplayPreset replayPreset;
    private final ByteString customReplayId;
    private final ScheduledExecutorService retryScheduler;
    // Replay should be stored in replay store as bytes since replays are opaque.
    private volatile ByteString storedReplay;
    private final CountDownLatch subscriptionLatch = new CountDownLatch(1);
    public static DatabaseService service = new DatabaseService();
    //public static KafkaService kafka = new KafkaService();
    private static final ExecutorService workerThreadPool = Executors.newFixedThreadPool(5);
    private static final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    private static final SalesforceService client = new SalesforceService();

    public Subscribe(ExampleConfigurations exampleConfigurations) {
        super(exampleConfigurations);
        isActive.set(true);
        this.exampleConfigurations = exampleConfigurations;
        this.BATCH_SIZE = Math.min(5, exampleConfigurations.getNumberOfEventsToSubscribeInEachFetchRequest());
        this.responseStreamObserver = getDefaultResponseStreamObserver();
        this.setupTopicDetails(exampleConfigurations.getTopic(), false, false);
        this.replayPreset = exampleConfigurations.getReplayPreset();
        this.customReplayId = exampleConfigurations.getReplayId();
        this.retryScheduler = Executors.newScheduledThreadPool(1);
    }

    /**
     * Function to start the subscription.
     */
    public void startSubscription() {
        logger.info("Subscription started for topic: " + busTopicName + ".");
        fetch(BATCH_SIZE, busTopicName, replayPreset, customReplayId);

        // Wait for subscription to complete without blocking the calling thread
        try {
            subscriptionLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.warn("Subscription interrupted for start Subscription in Main Class");
        }
    }

    /** Helper function to send FetchRequests.
     * @param providedBatchSize
     * @param providedTopicName
     * @param providedReplayPreset
     * @param providedReplayId
     */
    public void fetch(int providedBatchSize, String providedTopicName, ReplayPreset providedReplayPreset, ByteString providedReplayId) {
        serverStream = asyncStub.subscribe(this.responseStreamObserver);
        FetchRequest.Builder fetchRequestBuilder = FetchRequest.newBuilder()
                .setNumRequested(providedBatchSize)
                .setTopicName(providedTopicName)
                .setReplayPreset(providedReplayPreset);
        if (providedReplayPreset == ReplayPreset.CUSTOM) {
            logger.info("Subscription has Replay Preset set to CUSTOM. In this case, the events will be delivered from provided ReplayId.");
            fetchRequestBuilder.setReplayId(providedReplayId);
        }
        serverStream.onNext(fetchRequestBuilder.build());
    }

    /**
     * Function to decide the delay (in ms) in sending FetchRequests using
     * Binary Exponential Backoff - Waits for 2^(Max Number of Retries - Retries Left) * 1000.
     */
    public long getBackoffWaitTime() {
        return (long) (Math.pow(2, MAX_RETRIES - retriesLeft.get()) * 1000);
    }

    /**
     * Helper function to halt the current thread.
     */
    public void waitInMillis(long duration) {
        synchronized (this) {
            try {
                this.wait(duration);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    /**
     * Creates a StreamObserver for handling the incoming FetchResponse messages from the server.
     *
     * @return
     */
    private StreamObserver<FetchResponse> getDefaultResponseStreamObserver() {
        return new StreamObserver<FetchResponse>() {
            @Override
            public void onNext(FetchResponse fetchResponse) {
                for(ConsumerEvent ce : fetchResponse.getEventsList()) {
                    try {
                        processEvent(ce);
                    } catch (Exception e) {
                        logger.info(e.toString());
                    }
                    receivedEvents.addAndGet(1);
                }
                // Latest replayId stored for any future FetchRequests with CUSTOM ReplayPreset.
                // NOTE: Replay IDs are opaque in nature and should be stored and used as bytes without any conversion.
                storedReplay = fetchResponse.getLatestReplayId();

                // Reset retry count
                if (retriesLeft.get() != MAX_RETRIES) {
                    retriesLeft.set(MAX_RETRIES);
                }

                // Implementing a basic flow control strategy where the next fetchRequest is sent only after the
                // requested number of events in the previous fetchRequest(s) are received.
                // NOTE: This block may need to be implemented before the processing of events if event processing takes
                // a long time. There is a 70s timeout period during which, if pendingNumRequested is 0 and no events are
                // further requested then the stream will be closed.
                if (fetchResponse.getPendingNumRequested() == 0) {
                    fetchMore(BATCH_SIZE);
                }
            }

            @Override
            public void onError(Throwable t) {
                printStatusRuntimeException("Error during Subscribe", (Exception) t);
                logger.info("Retries remaining: " + retriesLeft.get());
                if (retriesLeft.get() == 0) {
                    logger.info("Exhausted all retries. Closing Subscription.");
                    isActive.set(false);
                    subscriptionLatch.countDown(); // Release the latch
                }else {
                    retriesLeft.decrementAndGet();
                    Metadata trailers = ((StatusRuntimeException)t).getTrailers() != null ? ((StatusRuntimeException)t).getTrailers() : null;
                    String errorCode = (trailers != null && trailers.get(Metadata.Key.of("error-code", Metadata.ASCII_STRING_MARSHALLER)) != null) ?
                            trailers.get(Metadata.Key.of("error-code", Metadata.ASCII_STRING_MARSHALLER)) : null;

                    // Closing the old stream for sanity
                    serverStream.onCompleted();

                    Status status = ((StatusRuntimeException) t).getStatus();
                    if (status.getCode() == Status.Code.UNAUTHENTICATED ||
                            (errorCode != null && errorCode.contains("auth"))) {
                        logger.info("Authentication error detected. Re-authenticating...");
                        try {
                            recreateStubs();
                            logger.info("Re-authentication successful.");
                        } catch (Exception e) {
                            logger.error("Re-authentication failed", e);
                            isActive.set(false);
                            subscriptionLatch.countDown();
                            return;
                        }
                    }

                    ReplayPreset retryReplayPreset = ReplayPreset.LATEST;
                    ByteString retryReplayId = null;
                    long retryDelay = 0;

                    // Retry strategies that can be implemented based on the error type.
                    if (errorCode != null && (errorCode.contains(ERROR_REPLAY_ID_VALIDATION_FAILED) || errorCode.contains(ERROR_REPLAY_ID_INVALID))) {
                        logger.info("Invalid or no replayId provided in FetchRequest for CUSTOM Replay. Trying again with EARLIEST Replay.");
                        retryDelay = getBackoffWaitTime();
                        retryReplayPreset = ReplayPreset.EARLIEST;
                    } else if (errorCode != null && errorCode.contains(ERROR_SERVICE_UNAVAILABLE)) {
                        logger.info("Service currently unavailable. Trying again with LATEST Replay.");
                        retryDelay = SERVICE_UNAVAILABLE_WAIT_BEFORE_RETRY_SECONDS * 1000;
                    } else {
                        retryDelay = getBackoffWaitTime();
                        if (storedReplay != null) {
                            logger.info("Retrying with Stored Replay.");
                            retryReplayPreset = ReplayPreset.CUSTOM;
                            retryReplayId = getStoredReplay();
                        } else {
                            logger.info("Retrying with LATEST Replay.");;
                        }

                    }
                    logger.info("Retrying in " + retryDelay + "ms.");
                    retryScheduler.schedule(new RetryRequestSender(retryReplayPreset, retryReplayId), retryDelay, TimeUnit.MILLISECONDS);
                }
            }

            @Override
            public void onCompleted() {
                logger.info("Call completed by server. Closing Subscription.");
                isActive.set(false);
                subscriptionLatch.countDown();
            }
        };
    }

    /**
     * A Runnable class that is used to send the FetchRequests by making a new Subscribe call while retrying on
     * receiving an error. This is done in order to avoid blocking the thread while waiting for retries. This class is
     * passed to the ScheduledExecutorService which will asynchronously send the FetchRequests during retries.
     */
    private class RetryRequestSender implements Runnable {
        private ReplayPreset retryReplayPreset;
        private ByteString retryReplayId;
        public RetryRequestSender(ReplayPreset replayPreset, ByteString replayId) {
            this.retryReplayPreset = replayPreset;
            this.retryReplayId = replayId;
        }

        @Override
        public void run() {
            fetch(BATCH_SIZE, busTopicName, retryReplayPreset, retryReplayId);
            logger.info("Retry FetchRequest Sent.");
        }
    }

    /**
     * Helper function to process the events received.
     */
    private void processEvent(ConsumerEvent ce) throws IOException {
        Schema writerSchema = getSchema(ce.getEvent().getSchemaId());
        this.storedReplay = ce.getReplayId();
        GenericRecord record = deserialize(writerSchema, ce.getEvent().getPayload());
        Parser parse = new Parser();
        parse.parseRecord(record,writerSchema.getName());
    }

    /**
     * Helper function to get the schema of an event if it does not already exist in the schema cache.
     */
    public Schema getSchema(String schemaId) {
        return schemaCache.computeIfAbsent(schemaId, id -> {
            SchemaRequest request = SchemaRequest.newBuilder().setSchemaId(id).build();
            String schemaJson = blockingStub.getSchema(request).getSchemaJson();
            return (new Schema.Parser()).parse(schemaJson);
        });
    }

    /**
     * Helps keep the subscription active by sending FetchRequests at regular intervals.
     *
     * @param numEvents
     */
    public void fetchMore(int numEvents) {
        FetchRequest fetchRequest = FetchRequest.newBuilder().setTopicName(this.busTopicName)
                .setNumRequested(numEvents).build();
        serverStream.onNext(fetchRequest);
    }

    /**
     * General getters and setters.
     */
    public AtomicInteger getReceivedEvents() {
        return receivedEvents;
    }

    public void updateReceivedEvents(int delta) {
        receivedEvents.addAndGet(delta);
    }

    public int getBatchSize() {
        return BATCH_SIZE;
    }
    public ByteString getStoredReplay() {
        return storedReplay;
    }

    public void setStoredReplay(ByteString storedReplay) {
        this.storedReplay = storedReplay;
    }

    /**
     * Closes the connection when the task is complete.
     */
    @Override
    public synchronized void close() {
        try {
            if (serverStream != null) {
                serverStream.onCompleted();
            }
            if (retryScheduler != null) {
                retryScheduler.shutdown();
            }
        } catch (Exception e) {
            logger.info(e.toString());
        }
        super.close();
    }

    public static void sub(String topic) throws IOException {
        ExampleConfigurations exampleConfig = new ExampleConfigurations("arguments.yaml");
        exampleConfig.setTopic(topic);
        workerThreadPool.submit(() -> {
            try (Subscribe subscribe = new Subscribe(exampleConfig)) {
                    subscribe.startSubscription();
            } catch (Exception e) {
                printStatusRuntimeException("Error during Subscribe for topic: " + topic, e);
            }

            System.out.printf("Consumer finished for topic %s\nThread Name: %s\nThread ID: %d%n",
                    topic, Thread.currentThread().getName(), Thread.currentThread().getId());
        });
    }

    public static void main(String[] args) throws Exception {

        scheduler.scheduleWithFixedDelay(() -> {
            try{
                Utility.logMemoryUsage("Scheduler Beginning");
                client.authenticate();
                client.queryEventLogFiles();
                Utility.logMemoryUsage("Scheduler End");
            } catch (Exception e) {
                System.out.println(" Main Scheduler log files "+e);
            }
        }, 5, 65, TimeUnit.MINUTES);

        List<String> topics = ExampleConfigurations.TopicConfiguration("arguments.yaml");
        for (String topic : topics) {
            logger.info("In for loop for subscription for topic {}", topic);
            sub(topic);
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down worker pool...");
            workerThreadPool.shutdown();
            try {
                if (!workerThreadPool.awaitTermination(10, TimeUnit.SECONDS)) {
                    workerThreadPool.shutdownNow();
                }
            } catch (InterruptedException e) {
                workerThreadPool.shutdownNow();
            }
            //KafkaService.shutdown();
            DatabaseService.shutdown();
            logger.info("Shutdown complete");
        }));
    }
}
