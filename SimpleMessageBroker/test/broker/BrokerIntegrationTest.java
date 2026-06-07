package broker;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.Socket;
import java.net.SocketTimeoutException;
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

            System.out.println("ALL TESTS PASSED");
        } finally {
            if (publisher != null) publisher.disconnect();
            if (subscriber != null) subscriber.disconnect();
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
}
