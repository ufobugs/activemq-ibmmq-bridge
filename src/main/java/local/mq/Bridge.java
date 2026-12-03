package local.mq;

import com.ibm.mq.jms.MQConnectionFactory;
import com.ibm.mq.jms.MQQueue;
import com.ibm.msg.client.wmq.WMQConstants;
import org.apache.activemq.ActiveMQConnectionFactory;

import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.DeliveryMode;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;
import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class Bridge {
    private static final Logger LOG = Logger.getLogger(Bridge.class.getName());
    private static final long BATCH_WINDOW_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private final Config config;
    private final ActiveMQConnectionFactory sourceFactory;
    private final MQConnectionFactory targetFactory;
    private final MQQueue targetQueue;
    private final BatchMetrics metrics;
    private final AtomicBoolean stopping = new AtomicBoolean();

    private Bridge(Config config) throws JMSException {
        this.config = config;
        metrics = config.metricsEnabled() ? new BatchMetrics() : null;
        sourceFactory = new ActiveMQConnectionFactory(config.sourceUrl());
        sourceFactory.getPrefetchPolicy().setQueuePrefetch(config.batchSize());
        sourceFactory.getRedeliveryPolicy().setMaximumRedeliveries(-1);
        if (!config.sourceTransacted()) {
            sourceFactory.setSendAcksAsync(true);
        }

        targetFactory = new MQConnectionFactory();
        targetFactory.setTransportType(WMQConstants.WMQ_CM_CLIENT);
        targetFactory.setHostName(config.targetHost());
        targetFactory.setPort(config.targetPort());
        targetFactory.setQueueManager(config.targetManager());
        targetFactory.setChannel(config.targetChannel());

        targetQueue = new MQQueue();
        targetQueue.setBaseQueueName(config.targetQueue());
        targetQueue.setTargetClient(WMQConstants.WMQ_TARGET_DEST_MQ);
        targetQueue.setCCSID(1208);
    }

    public static void main(String[] args) throws InterruptedException {
        if (args.length != 1) {
            System.err.println("Usage: java -jar mq-bridge.jar <bridge.properties>");
            System.exit(2);
        }
        try {
            startWorkers(Config.load(Path.of(args[0])));
        } catch (IOException | IllegalArgumentException | JMSException error) {
            LOG.log(Level.SEVERE, "Could not load bridge configuration", error);
            System.exit(2);
        }
    }

    private static void startWorkers(Config config) throws JMSException, InterruptedException {
        List<Bridge> bridges = new ArrayList<>();
        List<Thread> workers = new ArrayList<>();
        CountDownLatch finished = new CountDownLatch(config.consumers());
        for (int i = 1; i <= config.consumers(); i++) {
            Bridge bridge = new Bridge(config);
            bridges.add(bridge);
            workers.add(new Thread(() -> {
                try {
                    bridge.run();
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                } finally {
                    finished.countDown();
                }
            }, "bridge-consumer-" + i));
        }
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            bridges.forEach(bridge -> bridge.stopping.set(true));
            try {
                finished.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        }, "bridge-shutdown"));
        workers.forEach(Thread::start);
        finished.await();
    }

    private void run() throws InterruptedException {
        while (!stopping.get()) {
            try {
                forward();
            } catch (JMSException error) {
                if (!stopping.get()) {
                    LOG.log(Level.WARNING, Thread.currentThread().getName() + ": Forwarding paused. Retrying in "
                            + config.retrySeconds() + " seconds.", error);
                    for (int elapsed = 0; elapsed < config.retrySeconds() && !stopping.get(); elapsed++) {
                        TimeUnit.SECONDS.sleep(1);
                    }
                }
            }
        }
    }

    private void forward() throws JMSException {
        AtomicReference<JMSException> connectionFailure = new AtomicReference<>();
        try (Connection source = connect(sourceFactory, config.sourceUser(), config.sourcePassword())) {
            source.setExceptionListener(error -> connectionFailure.compareAndSet(null, error));
            source.start();
            try (Session input = source.createSession(config.sourceTransacted(),
                         config.sourceTransacted() ? Session.SESSION_TRANSACTED : Session.AUTO_ACKNOWLEDGE);
                 Connection target = connect(targetFactory, config.targetUser(), config.targetPassword());
                 Session output = target.createSession(true, Session.SESSION_TRANSACTED);
                 MessageProducer producer = output.createProducer(targetQueue);
                 MessageConsumer consumer = input.createConsumer(input.createQueue(config.sourceQueue()))) {
                target.setExceptionListener(error -> connectionFailure.compareAndSet(null, error));
                producer.setDeliveryMode(DeliveryMode.PERSISTENT);
                LOG.info(() -> Thread.currentThread().getName() + ": Forwarding ActiveMQ queue " + config.sourceQueue()
                        + " to IBM MQ queue " + config.targetQueue()
                        + " (ActiveMQ ack mode: " + (config.sourceTransacted() ? "transactional" : "auto") + ")");

                while (!stopping.get()) {
                    if (metrics != null) {
                        metrics.reportIfDue();
                    }
                    JMSException failure = connectionFailure.get();
                    if (failure != null) {
                        throw failure;
                    }
                    Message message = consumer.receive(1000);
                    if (message == null || (stopping.get() && config.sourceTransacted())) {
                        continue;
                    }
                    forwardBatch(message, consumer, input, producer, output);
                }
            }
        }
    }

    private void forwardBatch(Message first, MessageConsumer consumer, Session input,
                              MessageProducer producer, Session output) throws JMSException {
        long deadline = System.nanoTime() + BATCH_WINDOW_NANOS;
        Message message = first;
        int count = 0;
        while (message != null) {
            if (!(message instanceof TextMessage text)) {
                throw new JMSException("Expected TextMessage. Source message ID: "
                        + message.getJMSMessageID() + ", type: " + message.getClass().getName());
            }
            producer.send(output.createTextMessage(text.getText()));
            count++;
            long remaining = deadline - System.nanoTime();
            if (count == config.batchSize() || remaining <= 0 || stopping.get()) {
                break;
            }
            message = consumer.receive(Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining)));
        }
        if (stopping.get() && config.sourceTransacted()) {
            return;
        }
        long commitStarted = metrics == null ? 0 : System.nanoTime();
        output.commit();
        if (metrics != null) {
            metrics.record(count, System.nanoTime() - commitStarted);
        }
        if (config.sourceTransacted()) {
            input.commit();
        }
    }

    private static final class BatchMetrics {
        private static final long INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(10);
        private long windowStarted = System.nanoTime();
        private long messages;
        private long batches;
        private long commitNanos;
        private long maxCommitNanos;

        private void record(int count, long elapsedNanos) {
            messages += count;
            batches++;
            commitNanos += elapsedNanos;
            maxCommitNanos = Math.max(maxCommitNanos, elapsedNanos);
        }

        private void reportIfDue() {
            long now = System.nanoTime();
            long elapsed = now - windowStarted;
            if (elapsed < INTERVAL_NANOS) {
                return;
            }
            double seconds = elapsed / 1_000_000_000d;
            double avgBatch = batches == 0 ? 0 : (double) messages / batches;
            double avgCommitMs = batches == 0 ? 0 : commitNanos / 1_000_000d / batches;
            LOG.info(String.format(Locale.ROOT,
                    "%s: IBM MQ metrics windowSeconds=%.1f committedMessages=%d messagesPerSecond=%.1f "
                            + "committedBatches=%d avgBatchSize=%.1f avgCommitMs=%.2f maxCommitMs=%.2f",
                    Thread.currentThread().getName(), seconds, messages, messages / seconds,
                    batches, avgBatch, avgCommitMs, maxCommitNanos / 1_000_000d));
            windowStarted = now;
            messages = 0;
            batches = 0;
            commitNanos = 0;
            maxCommitNanos = 0;
        }
    }

    private static Connection connect(ConnectionFactory factory, String user, String password)
            throws JMSException {
        return user.isEmpty() ? factory.createConnection() : factory.createConnection(user, password);
    }

    private record Config(String sourceUrl, String sourceQueue, boolean sourceTransacted,
                          String sourceUser, String sourcePassword, String targetHost, int targetPort,
                          String targetManager, String targetChannel, String targetQueue, String targetUser,
                          String targetPassword, int retrySeconds, int batchSize, int consumers,
                          boolean metricsEnabled) {
        private static Config load(Path path) throws IOException {
            Properties properties = new Properties();
            try (Reader reader = Files.newBufferedReader(path)) {
                properties.load(reader);
            }
            String sourceUser = properties.getProperty("activemq.user", "").trim();
            String targetUser = properties.getProperty("ibmmq.user", "").trim();
            String queue = required(properties, "ibmmq.queue");
            if (!queue.matches("[A-Za-z0-9._/%-]{1,48}")) {
                throw new IllegalArgumentException("Invalid ibmmq.queue");
            }
            boolean sourceTransacted = switch (properties.getProperty("activemq.ack.mode", "transactional").trim()) {
                case "transactional" -> true;
                case "auto" -> false;
                default -> throw new IllegalArgumentException("activemq.ack.mode must be transactional or auto");
            };
            boolean metricsEnabled = switch (properties.getProperty("bridge.metrics.enabled", "false").trim()) {
                case "true" -> true;
                case "false" -> false;
                default -> throw new IllegalArgumentException("bridge.metrics.enabled must be true or false");
            };
            return new Config(required(properties, "activemq.url"), required(properties, "activemq.queue"),
                    sourceTransacted,
                    sourceUser, password(sourceUser, properties.getProperty("activemq.password"),
                            "activemq.password or the ACTIVEMQ_PASSWORD environment variable",
                            "ACTIVEMQ_PASSWORD"),
                    required(properties, "ibmmq.host"), number(properties, "ibmmq.port", "1414", 65535),
                    required(properties, "ibmmq.queueManager"), required(properties, "ibmmq.channel"),
                    queue, targetUser, password(targetUser, null,
                            "the IBMMQ_PASSWORD environment variable", "IBMMQ_PASSWORD"),
                    number(properties, "retry.seconds", "5", Integer.MAX_VALUE),
                    number(properties, "bridge.batch.size", "500", Integer.MAX_VALUE),
                    number(properties, "bridge.consumers", "2", Integer.MAX_VALUE), metricsEnabled);
        }

        private static String required(Properties properties, String key) {
            String value = properties.getProperty(key, "").trim();
            if (value.isEmpty()) {
                throw new IllegalArgumentException("Missing property: " + key);
            }
            return value;
        }

        private static String password(String user, String configured, String location, String variable) {
            if (user.isEmpty()) {
                return null;
            }
            String password = configured != null ? configured : System.getenv(variable);
            if (password == null) {
                throw new IllegalArgumentException("Set " + location);
            }
            return password;
        }

        private static int number(Properties properties, String key, String fallback, int maximum) {
            try {
                int value = Integer.parseInt(properties.getProperty(key, fallback).trim());
                if (value > 0 && value <= maximum) {
                    return value;
                }
            } catch (NumberFormatException ignored) {
                // Report the property name below.
            }
            throw new IllegalArgumentException(key + " must be an integer from 1 to " + maximum);
        }
    }
}
