package broker;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * 图书借阅系统演示 + 吞吐率测试
 *
 * 演示场景：消息中间件在图书借阅系统中的应用
 *   book.borrowed — 借书
 *   book.returned — 还书
 *   book.reserved — 预约
 *   book.overdue  — 逾期
 *
 * 订阅者：通知服务 / 库存服务 / 统计服务
 * 发布者：图书借阅服务
 */
public class BookLendingDemo {

    /** 演示用端口，可通过环境变量 BROKER_PORT 覆盖 */
    public static final int BROKER_PORT =
            System.getenv("BROKER_PORT") != null
                    ? Integer.parseInt(System.getenv("BROKER_PORT"))
                    : 9999;

    public static final String TOPIC_BORROWED = "book.borrowed";
    public static final String TOPIC_RETURNED = "book.returned";
    public static final String TOPIC_RESERVED = "book.reserved";
    public static final String TOPIC_OVERDUE  = "book.overdue";

    private static MessageBroker broker;
    private static BrokerClient bookService;
    private static BrokerClient notificationService;
    private static BrokerClient inventoryService;
    private static BrokerClient statisticsService;

    public static void main(String[] args) throws Exception {
        System.out.println("================================================");
        System.out.println("  图书借阅系统 -- 简易消息中间件演示");
        System.out.println("  事件驱动架构 / 发布/订阅模式");
        System.out.println("================================================");
        System.out.println();

        // ============ 第1步：启动 Broker ============
        System.out.println(">>> 第1步：启动消息中间件 Broker <<<");
        broker = new MessageBroker(BROKER_PORT);
        broker.start();
        Thread.sleep(300);

        // ============ 第2步：创建订阅者 ============
        System.out.println("\n>>> 第2步：创建订阅者 <<<");

        notificationService = new BrokerClient("通知服务", "localhost", BROKER_PORT,
                msg -> System.out.println("  [通知服务] onEvent -> "
                        + msg.getTopic() + " | " + msg.getPayload()));
        notificationService.connect();
        notificationService.subscribe(TOPIC_BORROWED);
        notificationService.subscribe(TOPIC_RETURNED);
        notificationService.subscribe(TOPIC_RESERVED);
        notificationService.subscribe(TOPIC_OVERDUE);

        inventoryService = new BrokerClient("库存服务", "localhost", BROKER_PORT,
                msg -> {
                    String p = msg.getPayload();
                    if (msg.getTopic().equals(TOPIC_BORROWED)) {
                        System.out.println("  [库存服务] onEvent -> 借出，库存-1 | " + p);
                    } else if (msg.getTopic().equals(TOPIC_RETURNED)) {
                        System.out.println("  [库存服务] onEvent -> 归还，库存+1 | " + p);
                    }
                });
        inventoryService.connect();
        inventoryService.subscribe(TOPIC_BORROWED);
        inventoryService.subscribe(TOPIC_RETURNED);

        statisticsService = new BrokerClient("统计服务", "localhost", BROKER_PORT,
                msg -> System.out.println("  [统计服务] onEvent -> 记录: "
                        + msg.getTopic() + " | " + msg.getPayload()));
        statisticsService.connect();
        statisticsService.subscribe(TOPIC_BORROWED);
        statisticsService.subscribe(TOPIC_RETURNED);
        statisticsService.subscribe(TOPIC_RESERVED);
        statisticsService.subscribe(TOPIC_OVERDUE);

        Thread.sleep(200);

        // ============ 第3步：创建发布者 ============
        System.out.println("\n>>> 第3步：创建发布者（图书借阅服务）<<<");
        bookService = new BrokerClient("图书借阅服务", "localhost", BROKER_PORT, null);
        bookService.connect();
        Thread.sleep(200);

        // ============ 第4步：模拟图书借阅操作 ============
        System.out.println("\n>>> 第4步：模拟图书借阅操作 <<<");
        System.out.println("------------------------------------------------");

        simulateBorrow("B001", "软件架构与中间件", "张三");
        Thread.sleep(400);

        simulateBorrow("B002", "Java编程思想", "李四");
        Thread.sleep(400);

        simulateReturn("B001", "软件架构与中间件", "张三");
        Thread.sleep(400);

        simulateReserve("B003", "设计模式", "王五");
        Thread.sleep(400);

        simulateOverdue("B004", "数据结构与算法", "赵六", 5);
        Thread.sleep(400);

        System.out.println("------------------------------------------------");

        // ============ 第5步：吞吐率测试 ============
        runThroughputTest();

        // ============ 第6步：关闭系统 ============
        System.out.println("\n>>> 第6步：关闭系统 <<<");
        Thread.sleep(300);

        bookService.disconnect();
        notificationService.disconnect();
        inventoryService.disconnect();
        statisticsService.disconnect();
        Thread.sleep(200);
        broker.stop();

        System.out.println("\n演示结束。");
    }

    // ==================== 图书操作 ====================

    private static void simulateBorrow(String bookId, String bookName, String borrower) throws Exception {
        String payload = jsonObj(
                "\"bookId\":\"" + bookId + "\"",
                "\"bookName\":\"" + bookName + "\"",
                "\"borrower\":\"" + borrower + "\"",
                "\"action\":\"借出\"");
        System.out.println("\n  [借书] " + borrower + " 借了《" + bookName + "》");
        bookService.publish(TOPIC_BORROWED, payload);
    }

    private static void simulateReturn(String bookId, String bookName, String returner) throws Exception {
        String payload = jsonObj(
                "\"bookId\":\"" + bookId + "\"",
                "\"bookName\":\"" + bookName + "\"",
                "\"returner\":\"" + returner + "\"",
                "\"action\":\"归还\"");
        System.out.println("\n  [还书] " + returner + " 还了《" + bookName + "》");
        bookService.publish(TOPIC_RETURNED, payload);
    }

    private static void simulateReserve(String bookId, String bookName, String reserver) throws Exception {
        String payload = jsonObj(
                "\"bookId\":\"" + bookId + "\"",
                "\"bookName\":\"" + bookName + "\"",
                "\"reserver\":\"" + reserver + "\"",
                "\"action\":\"预约\"");
        System.out.println("\n  [预约] " + reserver + " 预约了《" + bookName + "》");
        bookService.publish(TOPIC_RESERVED, payload);
    }

    private static void simulateOverdue(String bookId, String bookName, String borrower, int days) throws Exception {
        String payload = jsonObj(
                "\"bookId\":\"" + bookId + "\"",
                "\"bookName\":\"" + bookName + "\"",
                "\"borrower\":\"" + borrower + "\"",
                "\"overdueDays\":" + days,
                "\"action\":\"逾期\"");
        System.out.println("\n  [逾期] " + borrower + " 逾期" + days + "天未还《" + bookName + "》");
        bookService.publish(TOPIC_OVERDUE, payload);
    }

    // ==================== 吞吐率测试 ====================

    private static void runThroughputTest() throws Exception {
        System.out.println("\n>>> 第5步：吞吐率等非功能指标测试 <<<");
        System.out.println("------------------------------------------------");

        final int MESSAGE_COUNT = 100;
        final String PERF_TOPIC = "perf.test";

        // 延迟以纳秒采集（System.nanoTime 单调、亚毫秒精度），单发布者单订阅者顺序到达
        final long[] latenciesNs = new long[MESSAGE_COUNT];
        final AtomicInteger receivedCount = new AtomicInteger(0);
        final CountDownLatch receivedLatch = new CountDownLatch(MESSAGE_COUNT);

        // 订阅者从 payload 中解析发布方写入的发送时间戳，计算真正的端到端延迟
        // （含 发布者→Broker→订阅者 全链路，而非仅 Broker 内部耗时）
        BrokerClient perfSubscriber = new BrokerClient("性能测试订阅者", "localhost", BROKER_PORT,
                msg -> {
                    long now = System.nanoTime();
                    long sentNs = parseLong(msg.getPayload(), "ts");
                    int idx = receivedCount.getAndIncrement();
                    if (idx < MESSAGE_COUNT) {
                        latenciesNs[idx] = now - sentNs;
                        receivedLatch.countDown();
                    }
                });
        perfSubscriber.connect();
        perfSubscriber.subscribe(PERF_TOPIC);
        Thread.sleep(100);

        // 开始计时，异步批量发布（不逐条等待 ACK，测量当前场景的投递吞吐）
        System.out.println("  开始发布 " + MESSAGE_COUNT + " 条测试消息（异步批量）...");
        long startTime = System.nanoTime();
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            String payload = "{\"seq\":" + i + ",\"ts\":" + System.nanoTime() + "}";
            bookService.publishNoWait(PERF_TOPIC, payload);
        }
        long publishEndTime = System.nanoTime();

        // 等待所有消息投递完成
        receivedLatch.await(30, TimeUnit.SECONDS);
        long endTime = System.nanoTime();

        int actualReceived = Math.min(receivedCount.get(), MESSAGE_COUNT);
        double totalTimeMs = (endTime - startTime) / 1_000_000.0;
        double publishTimeMs = (publishEndTime - startTime) / 1_000_000.0;

        // 吞吐率 = 成功投递数 / 从开始发布到全部接收完成的总时间
        double throughput = actualReceived > 0 ? actualReceived * 1000.0 / totalTimeMs : 0;

        // 延迟统计（纳秒 → 毫秒）
        double minLatency = Double.MAX_VALUE, maxLatency = 0, sumLatency = 0;
        for (int i = 0; i < actualReceived; i++) {
            double latMs = latenciesNs[i] / 1_000_000.0;
            if (latMs < minLatency) minLatency = latMs;
            if (latMs > maxLatency) maxLatency = latMs;
            sumLatency += latMs;
        }
        double avgLatency = actualReceived > 0 ? sumLatency / actualReceived : 0;

        // 输出结果
        System.out.println();
        System.out.println("  ========== 非功能指标测试结果 ==========");
        System.out.println("  测试消息总数:       " + MESSAGE_COUNT);
        System.out.println("  实际投递成功:       " + actualReceived);
        System.out.println("  消息丢失率:         " + (MESSAGE_COUNT - actualReceived) + " / " + MESSAGE_COUNT);
        System.out.println("  总耗时:             " + String.format("%.2f", totalTimeMs) + " ms");
        System.out.println("  其中发布耗时:       " + String.format("%.2f", publishTimeMs) + " ms");
        System.out.println("  吞吐率:             " + String.format("%.1f", throughput) + " 条/秒");
        System.out.println("  平均端到端延迟:     " + String.format("%.3f", avgLatency) + " ms");
        System.out.println("  最小延迟:           " + String.format("%.3f", actualReceived > 0 ? minLatency : 0) + " ms");
        System.out.println("  最大延迟:           " + String.format("%.3f", maxLatency) + " ms");
        System.out.println("  ==========================================");

        // 清理
        perfSubscriber.disconnect();
    }

    /** 从形如 {"seq":1,"ts":123456} 的简单 JSON 文本中提取某个数字字段。 */
    private static long parseLong(String json, String key) {
        String k = "\"" + key + "\":";
        int s = json.indexOf(k);
        if (s == -1) throw new IllegalArgumentException("缺少数字字段: " + key);
        s += k.length();
        int e = s;
        while (e < json.length() && "-0123456789".indexOf(json.charAt(e)) >= 0) e++;
        try {
            return Long.parseLong(json.substring(s, e));
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("非法数字字段: " + key, ex);
        }
    }

    // ==================== 工具方法 ====================

    private static String jsonObj(String... pairs) {
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < pairs.length; i++) {
            if (i > 0) sb.append(",");
            sb.append(pairs[i]);
        }
        sb.append("}");
        return sb.toString();
    }
}
