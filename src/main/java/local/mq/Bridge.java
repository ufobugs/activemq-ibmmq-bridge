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
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class Bridge {
    private static final Logger LOG = Logger.getLogger(Bridge.class.getName());

    private final Config config;
    private final ActiveMQConnectionFactory sourceFactory;
    private final MQConnectionFactory targetFactory;
    private final MQQueue targetQueue;
    private final AtomicBoolean stopping = new AtomicBoolean();

    private Bridge(Config config) throws JMSException {
        this.config = config;
        sourceFactory = new ActiveMQConnectionFactory(config.sourceUrl());
        sourceFactory.getPrefetchPolicy().setQueuePrefetch(1);
        sourceFactory.getRedeliveryPolicy().setMaximumRedeliveries(-1);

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
        Bridge bridge;
        try {
            bridge = new Bridge(Config.load(Path.of(args[0])));
        } catch (IOException | IllegalArgumentException | JMSException error) {
            LOG.log(Level.SEVERE, "Could not load bridge configuration", error);
            System.exit(2);
            return;
        }

        Thread worker = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            bridge.stopping.set(true);
            try {
                worker.join(10_000);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        }, "bridge-shutdown"));
        bridge.run();
    }

    private void run() throws InterruptedException {
        while (!stopping.get()) {
            try {
                forward();
            } catch (JMSException error) {
                if (!stopping.get()) {
                    LOG.log(Level.WARNING, "Forwarding paused. Retrying in "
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
            try (Session input = source.createSession(true, Session.SESSION_TRANSACTED);
                 MessageConsumer consumer = input.createConsumer(input.createQueue(config.sourceQueue()));
                 Connection target = connect(targetFactory, config.targetUser(), config.targetPassword());
                 Session output = target.createSession(true, Session.SESSION_TRANSACTED);
                 MessageProducer producer = output.createProducer(targetQueue)) {
                target.setExceptionListener(error -> connectionFailure.compareAndSet(null, error));
                producer.setDeliveryMode(DeliveryMode.PERSISTENT);
                source.start();
                LOG.info(() -> "Forwarding ActiveMQ queue " + config.sourceQueue()
                        + " to IBM MQ queue " + config.targetQueue());

                while (!stopping.get()) {
                    JMSException failure = connectionFailure.get();
                    if (failure != null) {
                        throw failure;
                    }
                    Message message = consumer.receive(1000);
                    if (message == null || stopping.get()) {
                        continue;
                    }
                    if (!(message instanceof TextMessage text)) {
                        throw new JMSException("Expected TextMessage. Source message ID: "
                                + message.getJMSMessageID() + ", type: " + message.getClass().getName());
                    }
                    producer.send(output.createTextMessage(text.getText()));
                    output.commit();
                    input.commit();
                }
            }
        }
    }

    private static Connection connect(ConnectionFactory factory, String user, String password)
            throws JMSException {
        return user.isEmpty() ? factory.createConnection() : factory.createConnection(user, password);
    }

    private record Config(String sourceUrl, String sourceQueue,
                          String sourceUser, String sourcePassword, String targetHost, int targetPort,
                          String targetManager, String targetChannel, String targetQueue, String targetUser,
                          String targetPassword, int retrySeconds) {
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
            return new Config(required(properties, "activemq.url"), required(properties, "activemq.queue"),
                    sourceUser, password(sourceUser, properties.getProperty("activemq.password"),
                            "activemq.password or the ACTIVEMQ_PASSWORD environment variable",
                            "ACTIVEMQ_PASSWORD"),
                    required(properties, "ibmmq.host"), number(properties, "ibmmq.port", "1414", 65535),
                    required(properties, "ibmmq.queueManager"), required(properties, "ibmmq.channel"),
                    queue, targetUser, password(targetUser, null,
                            "the IBMMQ_PASSWORD environment variable", "IBMMQ_PASSWORD"),
                    number(properties, "retry.seconds", "5", Integer.MAX_VALUE));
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
