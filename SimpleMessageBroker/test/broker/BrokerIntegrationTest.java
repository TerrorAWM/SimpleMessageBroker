package broker;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 零外部依赖集成测试：验证发布订阅、心跳保活和失活连接清理。
 */
public class BrokerIntegrationTest {

    public static void main(String[] args) throws Exception {
        MessageBroker broker = new MessageBroker(0, 800, 100);
        BrokerClient subscriber = null;
        BrokerClient publisher = null;

        try {
            broker.start();
            int port = broker.getPort();

            CountDownLatch deliveryLatch = new CountDownLatch(1);
            AtomicReference<Message> received = new AtomicReference<>();

            subscriber = new BrokerClient("测试订阅者", "localhost", port, message -> {
                received.set(message);
                deliveryLatch.countDown();
            }, 100);
            publisher = new BrokerClient("测试发布者", "localhost", port, null, 100);

            subscriber.connect();
            subscriber.subscribe("test.topic");
            publisher.connect();
            publisher.publish("test.topic", "{\"value\":42}");

            assertTrue(deliveryLatch.await(2, TimeUnit.SECONDS), "订阅者未收到发布消息");
            assertEquals("test.topic", received.get().getTopic(), "消息主题不一致");
            assertEquals("{\"value\":42}", received.get().getPayload(), "消息内容不一致");

            // 等待超过 Broker 超时时间，正常客户端应因持续发送 PING 而保持在线。
            long initialPongTime = subscriber.getLastPongTime();
            Thread.sleep(1200);
            assertTrue(subscriber.isConnected(), "订阅者心跳保活失败");
            assertTrue(publisher.isConnected(), "发布者心跳保活失败");
            assertTrue(subscriber.getLastPongTime() > initialPongTime, "订阅者未收到新的 PONG");

            verifyInactiveClientCleanup(port, broker);
            verifySpecialPayloadAndPub(port);
            verifyConcurrentRequests(port);

        } finally {
            if (publisher != null) publisher.disconnect();
            if (subscriber != null) subscriber.disconnect();
            broker.stop();
        }

        verifyReconnectAndSubscriptionRecovery();
        verifyConnectionLimit();
        System.out.println("ALL TESTS PASSED");
    }

    private static void verifySpecialPayloadAndPub(int port) throws Exception {
        String payload = "  中文 {\"quoted\":\"a\\\\b\"}\nsecond line\t ";
        String topic = "payload.\\\\quoted\"topic";
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Message> received = new AtomicReference<>();
        BrokerClient subscriber = new BrokerClient("特殊载荷订阅者", "localhost", port, message -> {
            received.set(message);
            latch.countDown();
        }, 100);
        BrokerClient publisher = new BrokerClient("异步发布者", "localhost", port, null, 100);
        try {
            subscriber.connect();
            subscriber.subscribe(topic);
            publisher.connect();
            publisher.publishNoWait(topic, payload);
            assertTrue(latch.await(2, TimeUnit.SECONDS), "PUB 消息未送达");
            assertEquals(topic, received.get().getTopic(), "特殊 topic 未无损还原");
            assertEquals(payload, received.get().getPayload(), "特殊 payload 未无损还原");
        } finally {
            publisher.disconnect();
            subscriber.disconnect();
        }
    }

    private static void verifyConcurrentRequests(int port) throws Exception {
        BrokerClient client = new BrokerClient("并发请求客户端", "localhost", port, null, 100);
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            client.connect();
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 40; i++) {
                final int index = i;
                futures.add(executor.submit(() -> {
                    client.publish("concurrent.test", "message-" + index);
                    return null;
                }));
            }
            for (Future<?> future : futures) future.get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
            client.disconnect();
        }
    }

    private static void verifyReconnectAndSubscriptionRecovery() throws Exception {
        MessageBroker broker = new MessageBroker(0, 1000, 100);
        BrokerClient subscriber = null;
        BrokerClient publisher = null;
        try {
            broker.start();
            int port = broker.getPort();
            CountDownLatch deliveryLatch = new CountDownLatch(1);
            subscriber = new BrokerClient("重连订阅者", "localhost", port,
                    message -> deliveryLatch.countDown(), 100, 30);
            subscriber.connect();
            subscriber.subscribe("reconnect.test");

            broker.stop();
            Thread.sleep(250);
            broker = new MessageBroker(port, 1000, 100);
            broker.start();
            MessageBroker restartedBroker = broker;
            waitUntil(() -> restartedBroker.getConnectedClientCount() == 1, 5000,
                    "客户端未重连到重启后的 Broker");

            publisher = new BrokerClient("重连测试发布者", "localhost", port, null, 100);
            publisher.connect();
            publisher.publish("reconnect.test", "after-restart");
            assertTrue(deliveryLatch.await(3, TimeUnit.SECONDS), "重连后订阅未恢复");
        } finally {
            if (publisher != null) publisher.disconnect();
            if (subscriber != null) subscriber.disconnect();
            broker.stop();
        }
    }

    private static void verifyConnectionLimit() throws Exception {
        MessageBroker broker = new MessageBroker(0, 5000, 100, 2);
        Socket first = null;
        Socket second = null;
        Socket rejected = null;
        try {
            broker.start();
            int port = broker.getPort();
            first = new Socket("localhost", port);
            second = new Socket("localhost", port);
            waitUntil(() -> broker.getConnectedClientCount() == 2, 2000, "前两个客户端未建立连接");

            rejected = new Socket("localhost", port);
            rejected.setSoTimeout(2000);
            BufferedReader rejectedIn = new BufferedReader(
                    new InputStreamReader(rejected.getInputStream(), "UTF-8"));
            assertTrue(rejectedIn.readLine() == null, "超过线程池上限的连接未被关闭");
            assertEquals(2, broker.getConnectedClientCount(), "连接数超过配置上限");
        } finally {
            if (rejected != null) rejected.close();
            if (second != null) second.close();
            if (first != null) first.close();
            broker.stop();
        }
    }

    private static void verifyInactiveClientCleanup(int port, MessageBroker broker) throws Exception {
        Socket inactiveSocket = new Socket("localhost", port);
        inactiveSocket.setSoTimeout(2500);
        PrintWriter out = new PrintWriter(
                new OutputStreamWriter(inactiveSocket.getOutputStream(), "UTF-8"), true);
        BufferedReader in = new BufferedReader(
                new InputStreamReader(inactiveSocket.getInputStream(), "UTF-8"));

        out.println("SUBSCRIBE stale.topic");
        assertEquals("OK SUBSCRIBED stale.topic", in.readLine(), "失活客户端订阅失败");

        long deadline = System.currentTimeMillis() + 2500;
        while (broker.getConnectedClientCount() > 2 && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertEquals(2, broker.getConnectedClientCount(), "Broker 未清理失活客户端");

        try {
            assertTrue(in.readLine() == null, "失活客户端连接仍可读取");
        } catch (SocketTimeoutException e) {
            throw new AssertionError("失活客户端连接未被关闭");
        } finally {
            inactiveSocket.close();
        }
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static void assertEquals(Object expected, Object actual, String message) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(message + "，expected=" + expected + ", actual=" + actual);
        }
    }

    private static void waitUntil(Check check, long timeoutMs, String message) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!check.evaluate() && System.currentTimeMillis() < deadline) Thread.sleep(20);
        assertTrue(check.evaluate(), message);
    }

    private interface Check {
        boolean evaluate() throws Exception;
    }
}
