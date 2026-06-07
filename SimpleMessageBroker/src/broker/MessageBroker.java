package broker;

import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 简易消息中间件 Broker（服务器）
 *
 * 核心设计：
 * - 使用 ServerSocket 监听客户端连接
 * - ConcurrentHashMap 管理主题→订阅者的映射
 * - LinkedBlockingQueue 作为消息缓冲队列
 * - 独立的分发线程从队列取消息并路由给订阅者
 * - 每个客户端连接由独立的 ClientHandler 线程处理
 */
public class MessageBroker {

    private final int port;
    private final long heartbeatTimeoutMs;
    private final long heartbeatCheckIntervalMs;
    private final int maxClientConnections;
    private ServerSocket serverSocket;
    private volatile boolean running = false;

    // 主题 → 订阅者集合（ConcurrentHashMap 保证线程安全）
    private final ConcurrentHashMap<String, Set<ClientHandler>> topicSubscribers = new ConcurrentHashMap<>();

    // 消息缓冲队列（BlockingQueue 实现生产者-消费者模式）
    private final LinkedBlockingQueue<Message> messageQueue = new LinkedBlockingQueue<>(10000);

    private Thread acceptThread;
    private Thread dispatchThread;
    private Thread heartbeatMonitorThread;

    // 客户端连接处理线程池：每个连接由池中线程处理，避免无上限创建线程
    private ExecutorService clientPool;

    // 所有客户端连接的集合，用于清理
    private final Set<ClientHandler> allClients = ConcurrentHashMap.newKeySet();

    public MessageBroker(int port) {
        this(port, 15000, 3000, 200);
    }

    public MessageBroker(int port, long heartbeatTimeoutMs, long heartbeatCheckIntervalMs) {
        this(port, heartbeatTimeoutMs, heartbeatCheckIntervalMs, 200);
    }

    public MessageBroker(int port, long heartbeatTimeoutMs, long heartbeatCheckIntervalMs,
                         int maxClientConnections) {
        if (maxClientConnections <= 0) {
            throw new IllegalArgumentException("maxClientConnections must be > 0");
        }
        this.port = port;
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
        this.heartbeatCheckIntervalMs = heartbeatCheckIntervalMs;
        this.maxClientConnections = maxClientConnections;
    }

    /**
     * 启动 Broker
     */
    public void start() throws IOException {
        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new InetSocketAddress(port));
        running = true;

        // 客户端连接线程池（带上限的缓存池，线程空闲 60s 回收，线程为守护线程）
        clientPool = new ThreadPoolExecutor(
                0, maxClientConnections, 60L, TimeUnit.SECONDS,
                new SynchronousQueue<>(),
                new ThreadFactory() {
                    private final AtomicInteger seq = new AtomicInteger();
                    public Thread newThread(Runnable r) {
                        Thread t = new Thread(r, "Broker-Client-" + seq.getAndIncrement());
                        t.setDaemon(true);
                        return t;
                    }
                });

        // 启动接收连接线程
        acceptThread = new Thread(this::acceptConnections, "Broker-Accept");
        acceptThread.start();

        // 启动消息分发线程
        dispatchThread = new Thread(this::dispatchMessages, "Broker-Dispatch");
        dispatchThread.start();

        // 启动失活客户端清理线程
        heartbeatMonitorThread = new Thread(this::monitorHeartbeats, "Broker-Heartbeat-Monitor");
        heartbeatMonitorThread.setDaemon(true);
        heartbeatMonitorThread.start();

        System.out.println("[Broker] 消息中间件已启动，监听端口: " + getPort());
    }

    /**
     * 接收客户端连接的循环
     */
    private void acceptConnections() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                ClientHandler handler = new ClientHandler(socket);
                allClients.add(handler);
                try {
                    clientPool.execute(handler);
                } catch (RejectedExecutionException rejected) {
                    // 线程池已满（达到最大连接处理能力），拒绝该连接
                    System.err.println("[Broker] 连接数已达上限，拒绝新连接: " + socket.getInetAddress());
                    handler.closeConnection();
                    allClients.remove(handler);
                    continue;
                }
                System.out.println("[Broker] 新客户端连接: " + socket.getInetAddress());
            } catch (IOException e) {
                if (running) {
                    System.err.println("[Broker] 接收连接失败: " + e.getMessage());
                }
            }
        }
    }

    /**
     * 消息分发循环：从队列取消息，分发给对应主题的订阅者
     */
    private void dispatchMessages() {
        while (running) {
            try {
                // 阻塞等待消息
                Message msg = messageQueue.poll(500, TimeUnit.MILLISECONDS);
                if (msg == null) continue;

                Set<ClientHandler> subscribers = topicSubscribers.get(msg.getTopic());
                if (subscribers != null && !subscribers.isEmpty()) {
                    String wireMsg = msg.toWireFormat();
                    int delivered = 0;
                    for (ClientHandler sub : subscribers) {
                        // sendMessage 返回 false 表示该连接写入失败（已断开），立即清理
                        if (sub.sendMessage(wireMsg)) {
                            delivered++;
                        } else {
                            System.err.println("[Broker] 订阅者写入失败，清理失活连接: "
                                    + sub.getRemoteAddress());
                            sub.closeConnection();
                            removeClientFromAll(sub);
                        }
                    }
                    System.out.println("[Broker] 消息已分发: topic=" + msg.getTopic()
                            + ", 成功订阅者数=" + delivered);
                } else {
                    System.out.println("[Broker] 消息无订阅者: topic=" + msg.getTopic());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /**
     * 定期清理超过心跳超时时间未发送任何数据的客户端。
     */
    private void monitorHeartbeats() {
        while (running) {
            try {
                Thread.sleep(heartbeatCheckIntervalMs);
                long now = System.currentTimeMillis();
                for (ClientHandler client : allClients) {
                    if (now - client.getLastActivityTime() > heartbeatTimeoutMs) {
                        System.out.println("[Broker] 客户端心跳超时，关闭连接: "
                                + client.getRemoteAddress());
                        client.closeConnection();
                        removeClientFromAll(client);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /**
     * 停止 Broker
     */
    public void stop() {
        running = false;

        // 关闭所有客户端连接
        for (ClientHandler client : allClients) {
            client.closeConnection();
        }
        allClients.clear();

        // 关闭 server socket
        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
        } catch (IOException e) {
            // ignore
        }

        // 关闭客户端线程池
        if (clientPool != null) clientPool.shutdownNow();

        // 中断线程
        if (acceptThread != null) acceptThread.interrupt();
        if (dispatchThread != null) dispatchThread.interrupt();
        if (heartbeatMonitorThread != null) heartbeatMonitorThread.interrupt();

        System.out.println("[Broker] 消息中间件已停止");
    }

    public int getPort() {
        return serverSocket == null ? port : serverSocket.getLocalPort();
    }

    public int getConnectedClientCount() {
        return allClients.size();
    }

    // ==================== 订阅管理 ====================

    private void addSubscriber(String topic, ClientHandler client) {
        topicSubscribers.computeIfAbsent(topic, k -> ConcurrentHashMap.newKeySet()).add(client);
        System.out.println("[Broker] 客户端订阅主题: " + topic);
    }

    private void removeSubscriber(String topic, ClientHandler client) {
        Set<ClientHandler> subs = topicSubscribers.get(topic);
        if (subs != null) {
            subs.remove(client);
            if (subs.isEmpty()) {
                topicSubscribers.remove(topic);
            }
        }
        System.out.println("[Broker] 客户端取消订阅主题: " + topic);
    }

    private void removeClientFromAll(ClientHandler client) {
        for (Map.Entry<String, Set<ClientHandler>> entry : topicSubscribers.entrySet()) {
            entry.getValue().remove(client);
        }
        // 清理空集合
        topicSubscribers.entrySet().removeIf(e -> e.getValue().isEmpty());
        allClients.remove(client);
    }

    // ==================== 客户端连接处理器 ====================

    /**
     * 内部类：处理单个客户端连接
     * 每个 ClientHandler 运行在独立线程中
     */
    class ClientHandler implements Runnable {
        private final Socket socket;
        private BufferedWriter out;
        private BufferedReader in;
        private final BlockingQueue<String> outboundQueue = new ArrayBlockingQueue<>(1024);
        private volatile boolean connectionOpen = true;
        private Thread writerThread;
        private volatile long lastActivityTime = System.currentTimeMillis();

        public ClientHandler(Socket socket) {
            this.socket = socket;
        }

        @Override
        public void run() {
            try {
                in = new BufferedReader(new InputStreamReader(socket.getInputStream(), "UTF-8"));
                out = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), "UTF-8"));
                writerThread = new Thread(this::writeMessages,
                        "Broker-Writer-" + socket.getRemoteSocketAddress());
                writerThread.setDaemon(true);
                writerThread.start();

                String line;
                while ((line = in.readLine()) != null) {
                    lastActivityTime = System.currentTimeMillis();
                    if (line.trim().isEmpty()) continue;
                    handleLine(line);
                }
            } catch (IOException e) {
                // 客户端断开连接
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                closeConnection();
                removeClientFromAll(this);
                System.out.println("[Broker] 客户端断开连接: " + socket.getInetAddress());
            }
        }

        private void writeMessages() {
            try {
                while (connectionOpen) {
                    String line = outboundQueue.take();
                    out.write(line);
                    out.newLine();
                    out.flush();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (IOException e) {
                closeConnection();
            }
        }

        private void handleLine(String line) throws IOException, InterruptedException {
            if (line.startsWith("REQ ")) {
                int separator = line.indexOf(' ', 4);
                if (separator < 0) {
                    sendLine("RES 0 ERROR 非法请求");
                    return;
                }
                String requestId = line.substring(4, separator);
                String response = handleCommand(line.substring(separator + 1));
                sendLine("RES " + requestId + " " + response);
                return;
            }
            String response = handleCommand(line);
            if (response != null) sendLine(response);
        }

        private String handleCommand(String line) throws IOException {
            if (line.equals("PING")) {
                return "PONG";
            } else if (line.startsWith("SUBSCRIBE ")) {
                String topic = line.substring(10).trim();
                if (!isValidTopic(topic)) return "ERROR 主题不能为空且不能包含空格";
                addSubscriber(topic, this);
                return "OK SUBSCRIBED " + topic;
            } else if (line.startsWith("UNSUBSCRIBE ")) {
                String topic = line.substring(12).trim();
                if (!isValidTopic(topic)) return "ERROR 主题不能为空且不能包含空格";
                removeSubscriber(topic, this);
                return "OK UNSUBSCRIBED " + topic;
            } else if (line.startsWith("PUBLISH64 ")) {
                return handlePublish(line.substring(10), true, true);
            } else if (line.startsWith("PUB64 ")) {
                return handlePublish(line.substring(6), false, true);
            } else if (line.startsWith("PUBLISH ")) {
                return handlePublish(line.substring(8), true, false);
            } else if (line.startsWith("PUB ")) {
                return handlePublish(line.substring(4), false, false);
            } else if (line.equals("QUIT")) {
                closeConnection();
                return "OK BYE";
            }
            return "ERROR 未知命令: " + line;
        }

        /**
         * 解析并入队一条发布消息。
         * @param body  "PUBLISH "/"PUB " 之后的内容，形如 "<topic> <payload>"
         * @param ack   是否需要回送 OK/ERROR 响应
         */
        private String handlePublish(String body, boolean ack, boolean base64) {
            int spaceIdx = body.indexOf(' ');
            if (spaceIdx <= 0) {
                return ack ? "ERROR 格式错误, 应为: PUBLISH <topic> <payload>" : null;
            }
            String topic = body.substring(0, spaceIdx);
            String payload = body.substring(spaceIdx + 1);
            if (!isValidTopic(topic)) {
                return ack ? "ERROR 主题不能为空且不能包含空格" : null;
            }
            if (base64) {
                try {
                    payload = new String(Base64.getDecoder().decode(payload), "UTF-8");
                } catch (IllegalArgumentException | UnsupportedEncodingException e) {
                    return ack ? "ERROR payload Base64 格式错误" : null;
                }
            }
            if (!messageQueue.offer(new Message(topic, payload))) {
                System.err.println("[Broker] 消息队列已满，拒绝发布: topic=" + topic);
                return ack ? "ERROR 消息队列已满" : null;
            }
            System.out.println("[Broker] 收到发布消息: topic=" + topic);
            return ack ? "OK PUBLISHED " + topic : null;
        }

        /**
         * 向该客户端发送消息（由分发线程调用）。
         * @return true 表示写入成功；false 表示连接已失效（写入出错），需由调用方清理
         */
        public boolean sendMessage(String wireMsg) {
            try {
                sendLine("MESSAGE " + wireMsg);
                return true;
            } catch (IOException e) {
                return false;
            }
        }

        private void sendLine(String line) throws IOException {
            if (!connectionOpen || out == null) throw new EOFException("连接输出流尚未初始化");
            if (!outboundQueue.offer(line)) throw new IOException("客户端发送队列已满");
        }

        public void closeConnection() {
            connectionOpen = false;
            if (writerThread != null) writerThread.interrupt();
            try { if (socket != null && !socket.isClosed()) socket.close(); } catch (IOException e) {}
            try { if (in != null) in.close(); } catch (IOException e) {}
            try { if (out != null) out.close(); } catch (Exception e) {}
        }

        public long getLastActivityTime() {
            return lastActivityTime;
        }

        public SocketAddress getRemoteAddress() {
            return socket.getRemoteSocketAddress();
        }
    }

    private static boolean isValidTopic(String topic) {
        return topic != null && !topic.isEmpty()
                && topic.chars().noneMatch(Character::isWhitespace);
    }

    // ==================== 入口 ====================

    public static final int DEFAULT_PORT = 9999;

    public static void main(String[] args) throws Exception {
        // 端口可通过命令行参数或环境变量 BROKER_PORT 配置，默认 9999
        int port = DEFAULT_PORT;
        if (args.length > 0) {
            port = Integer.parseInt(args[0]);
        } else if (System.getenv("BROKER_PORT") != null) {
            port = Integer.parseInt(System.getenv("BROKER_PORT"));
        }
        MessageBroker broker = new MessageBroker(port);
        broker.start();

        // 等待回车键停止
        System.out.println("按回车键停止 Broker...");
        System.in.read();
        broker.stop();
    }
}
