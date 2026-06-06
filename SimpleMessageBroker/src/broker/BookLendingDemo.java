package broker;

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
        broker = new MessageBroker(9999);
        broker.start();
        Thread.sleep(300);

        // ============ 第2步：创建订阅者 ============
        System.out.println("\n>>> 第2步：创建订阅者 <<<");

        notificationService = new BrokerClient("通知服务", "localhost", 9999,
                msg -> System.out.println("  [通知服务] onEvent -> "
                        + msg.getTopic() + " | " + msg.getPayload()));
        notificationService.connect();
        notificationService.subscribe(TOPIC_BORROWED);
        notificationService.subscribe(TOPIC_RETURNED);
        notificationService.subscribe(TOPIC_RESERVED);
        notificationService.subscribe(TOPIC_OVERDUE);

        inventoryService = new BrokerClient("库存服务", "localhost", 9999,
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

        statisticsService = new BrokerClient("统计服务", "localhost", 9999,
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
        bookService = new BrokerClient("图书借阅服务", "localhost", 9999, null);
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

        // 用于收集延迟数据
        final long[] latencies = new long[MESSAGE_COUNT];
        final int[] receivedCount = {0};

        // 创建专用测试订阅者
        BrokerClient perfSubscriber = new BrokerClient("性能测试订阅者", "localhost", 9999,
                msg -> {
                    int idx = receivedCount[0];
                    if (idx < MESSAGE_COUNT) {
                        latencies[idx] = System.currentTimeMillis() - msg.getTimestamp();
                    }
                    receivedCount[0]++;
                });
        perfSubscriber.connect();
        perfSubscriber.subscribe(PERF_TOPIC);
        Thread.sleep(100);

        // 开始计时，批量发布
        System.out.println("  开始发布 " + MESSAGE_COUNT + " 条测试消息...");
        long startTime = System.currentTimeMillis();
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            bookService.publish(PERF_TOPIC, "{\"seq\":" + i + "}");
        }
        long publishEndTime = System.currentTimeMillis();

        // 等待所有消息投递完成
        long waitTimeout = startTime + 30000; // 最多等30秒
        while (receivedCount[0] < MESSAGE_COUNT && System.currentTimeMillis() < waitTimeout) {
            Thread.sleep(5);
        }
        long endTime = System.currentTimeMillis();

        int actualReceived = receivedCount[0];
        long totalTimeMs = endTime - startTime;
        long publishTimeMs = publishEndTime - startTime;

        // 计算吞吐率
        double throughput = actualReceived > 0
                ? actualReceived * 1000.0 / totalTimeMs
                : 0;

        // 计算延迟统计
        long minLatency = Long.MAX_VALUE;
        long maxLatency = Long.MIN_VALUE;
        long sumLatency = 0;
        for (int i = 0; i < actualReceived; i++) {
            long lat = latencies[i];
            if (lat < minLatency) minLatency = lat;
            if (lat > maxLatency) maxLatency = lat;
            sumLatency += lat;
        }
        double avgLatency = actualReceived > 0 ? sumLatency * 1.0 / actualReceived : 0;

        // 输出结果
        System.out.println();
        System.out.println("  ========== 非功能指标测试结果 ==========");
        System.out.println("  测试消息总数:       " + MESSAGE_COUNT);
        System.out.println("  实际投递成功:       " + actualReceived);
        System.out.println("  消息丢失率:         " + (MESSAGE_COUNT - actualReceived) + " / " + MESSAGE_COUNT);
        System.out.println("  总耗时:             " + totalTimeMs + " ms");
        System.out.println("  其中发布耗时:       " + publishTimeMs + " ms");
        System.out.println("  吞吐率:             " + String.format("%.1f", throughput) + " 条/秒");
        System.out.println("  平均端到端延迟:     " + String.format("%.2f", avgLatency) + " ms");
        System.out.println("  最小延迟:           " + minLatency + " ms");
        System.out.println("  最大延迟:           " + maxLatency + " ms");
        System.out.println("  ==========================================");

        // 清理
        perfSubscriber.disconnect();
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
