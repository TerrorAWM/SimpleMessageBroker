package broker;

import java.io.*;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.*;

/**
 * 消息中间件客户端 API
 *
 * 功能：
 * - 连接到 Broker（Socket 通信）
 * - 订阅/取消订阅主题
 * - 发布消息到指定主题（同步 publish / 异步 publishNoWait）
 * - 通过 onEvent 回调接口接收消息
 * - PING/PONG 心跳保活；检测到 Broker 失联后自动重连并恢复订阅
 *
 * 线程模型：
 * - 后台 reader 线程是唯一从 Socket 读取数据的线程
 * - MESSAGE 行 → 触发 listener.onEvent() 异步回调
 * - OK/ERROR 行 → 放入 responseQueue 供 subscribe/publish 等同步方法获取
 * - 每次请求-响应由 requestLock 串行化，避免并发调用时响应错配
 */
public class BrokerClient {

    /** 消息监听器回调接口（onEvent） */
    public interface MessageListener {
        void onEvent(Message message);
    }

    private final String clientId;
    private final String host;
    private final int port;
    private final MessageListener listener;
    private final long heartbeatIntervalMs;

    // 重连参数
    private final int maxReconnectAttempts;
    private final long reconnectDelayMs;
    /** 连续多久（毫秒）未收到 PONG 即判定 Broker 失联并触发重连 */
    private final long deadConnectionTimeoutMs;

    private volatile Socket socket;
    private volatile PrintWriter out;
    private volatile BufferedReader in;
    private Thread readerThread;
    private ScheduledExecutorService heartbeatExecutor;
    private volatile boolean connected = false;
    private volatile boolean reconnecting = false;
    private volatile long lastPongTime;

    /** 已订阅主题集合，重连后用于自动恢复订阅 */
    private final Set<String> subscriptions = ConcurrentHashMap.newKeySet();

    /** 同步响应队列：后台 reader 线程将 OK/ERROR 行放入此队列 */
    private final BlockingQueue<String> responseQueue = new LinkedBlockingQueue<>();

    /** 串行化"发送命令 + 等待响应"，保证响应与请求一一对应 */
    private final Object requestLock = new Object();

    /**
     * @param clientId 客户端标识
     * @param host     Broker 主机地址
     * @param port     Broker 端口
     * @param listener 消息回调（可为 null，仅发布消息时无需回调）
     */
    public BrokerClient(String clientId, String host, int port, MessageListener listener) {
        this(clientId, host, port, listener, 3000);
    }

    public BrokerClient(String clientId, String host, int port, MessageListener listener,
                        long heartbeatIntervalMs) {
        this.clientId = clientId;
        this.host = host;
        this.port = port;
        this.listener = listener;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        // 连续 5 个心跳周期未收到 PONG 即判定失联；重连最多 5 次，每次间隔 1 个心跳周期
        this.deadConnectionTimeoutMs = heartbeatIntervalMs * 5;
        this.maxReconnectAttempts = 5;
        this.reconnectDelayMs = heartbeatIntervalMs;
    }

    /**
     * 连接到 Broker
     */
    public void connect() throws IOException {
        openSocket();
        connected = true;
        startHeartbeat();
        System.out.println("[" + clientId + "] 已连接到 Broker " + host + ":" + port);
    }

    /** 建立 Socket 并启动该连接专属的 reader 线程 */
    private void openSocket() throws IOException {
        Socket s = new Socket(host, port);
        PrintWriter o = new PrintWriter(new OutputStreamWriter(s.getOutputStream(), "UTF-8"), true);
        BufferedReader i = new BufferedReader(new InputStreamReader(s.getInputStream(), "UTF-8"));
        synchronized (this) {
            this.socket = s;
            this.out = o;
            this.in = i;
        }
        lastPongTime = System.currentTimeMillis();

        // 每条连接绑定自己的 reader（捕获本连接的 in），避免重连切换流时新旧线程混读
        readerThread = new Thread(() -> readMessages(i), clientId + "-Reader");
        readerThread.setDaemon(true);
        readerThread.start();
    }

    /**
     * 订阅主题
     */
    public void subscribe(String topic) throws IOException {
        subscriptions.add(topic);
        String response = sendAndWait("SUBSCRIBE " + topic);
        System.out.println("[" + clientId + "] 订阅主题 [" + topic + "] → " + response);
    }

    /**
     * 取消订阅主题
     */
    public void unsubscribe(String topic) throws IOException {
        subscriptions.remove(topic);
        String response = sendAndWait("UNSUBSCRIBE " + topic);
        System.out.println("[" + clientId + "] 取消订阅 [" + topic + "] → " + response);
    }

    /**
     * 同步发布消息：发送后等待 Broker 的 OK/ERROR 确认（确认表示已被中间件接收入队）。
     * @param topic   主题
     * @param payload 消息体（字符串，通常为 JSON）
     */
    public void publish(String topic, String payload) throws IOException {
        String response = sendAndWait("PUBLISH " + topic + " " + payload);
        System.out.println("[" + clientId + "] 发布消息 → topic=[" + topic + "], 响应: " + response);
    }

    /**
     * 异步发布消息：发送后立即返回，不等待 ACK。
     * 适用于吞吐测试等高频场景，避免逐条请求-响应往返成为瓶颈。
     */
    public void publishNoWait(String topic, String payload) {
        sendCommand("PUB " + topic + " " + payload);
    }

    /**
     * 断开连接
     */
    public void disconnect() {
        connected = false;
        if (heartbeatExecutor != null) heartbeatExecutor.shutdownNow();
        try { sendCommand("QUIT"); } catch (Exception e) {}
        if (readerThread != null) readerThread.interrupt();
        closeStreams();
        System.out.println("[" + clientId + "] 已断开连接");
    }

    // ---- 内部方法 ----

    private void sendCommand(String cmd) {
        PrintWriter o;
        synchronized (this) {
            o = out;
        }
        if (o == null) {
            throw new IllegalStateException("客户端尚未连接");
        }
        o.println(cmd);
        o.flush();
    }

    /** 发送命令并等待其响应；整个过程串行化以保证响应不被其他请求抢走 */
    private String sendAndWait(String cmd) {
        synchronized (requestLock) {
            responseQueue.clear(); // 丢弃可能残留的过期响应
            sendCommand(cmd);
            return waitResponse();
        }
    }

    private void startHeartbeat() {
        heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, clientId + "-Heartbeat");
            thread.setDaemon(true);
            return thread;
        });
        // 用 fixedDelay 而非 fixedRate，避免重连耗时导致任务堆积
        heartbeatExecutor.scheduleWithFixedDelay(() -> {
            if (!connected) return;
            try {
                sendCommand("PING");
            } catch (Exception e) {
                // 发送失败，连接可能已断，交由下面的失联判定处理
            }
            // 失联检测：长时间未收到 PONG 则尝试重连
            if (System.currentTimeMillis() - lastPongTime > deadConnectionTimeoutMs) {
                attemptReconnect();
            }
        }, heartbeatIntervalMs, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    /**
     * 检测到 Broker 失联后尝试重连，并恢复此前的订阅关系。
     */
    private void attemptReconnect() {
        if (!connected || reconnecting) return;
        reconnecting = true;
        System.out.println("[" + clientId + "] 检测到连接异常，开始重连...");
        closeStreams();
        try {
            for (int attempt = 1; connected && attempt <= maxReconnectAttempts; attempt++) {
                try {
                    openSocket();
                    // 恢复订阅
                    for (String topic : subscriptions) {
                        sendCommand("SUBSCRIBE " + topic);
                    }
                    System.out.println("[" + clientId + "] 重连成功（第 " + attempt + " 次尝试），已恢复 "
                            + subscriptions.size() + " 个订阅");
                    return;
                } catch (IOException e) {
                    System.err.println("[" + clientId + "] 第 " + attempt + " 次重连失败: " + e.getMessage());
                    try {
                        Thread.sleep(reconnectDelayMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
            System.err.println("[" + clientId + "] 重连失败，已放弃");
        } finally {
            reconnecting = false;
        }
    }

    /**
     * 阻塞等待同步响应（从 responseQueue 中取）
     */
    private String waitResponse() {
        try {
            return responseQueue.poll(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * 后台线程：读取 Broker 响应（每条连接一个，读取自身绑定的 reader）
     * - MESSAGE 行 → 触发 listener.onEvent() 回调
     * - PONG 行   → 更新心跳时间
     * - 其他行（OK/ERROR）→ 放入 responseQueue 供同步方法消费
     */
    private void readMessages(BufferedReader reader) {
        try {
            String line;
            while (connected && (line = reader.readLine()) != null) {
                if (line.startsWith("MESSAGE ")) {
                    String jsonStr = line.substring(8).trim();
                    try {
                        Message msg = Message.fromJson(jsonStr);
                        if (listener != null) {
                            listener.onEvent(msg);
                        }
                    } catch (Exception e) {
                        System.err.println("[" + clientId + "] 解析消息失败: " + e.getMessage());
                    }
                } else if (line.equals("PONG")) {
                    lastPongTime = System.currentTimeMillis();
                } else {
                    // 同步响应（OK/ERROR），放入队列供 subscribe/publish/unsubscribe 消费
                    responseQueue.put(line);
                }
            }
        } catch (IOException e) {
            // 连接断开：若仍处于"已连接"状态且未在重连中，说明是异常断开
            if (connected && !reconnecting) {
                System.err.println("[" + clientId + "] 读取消息异常: " + e.getMessage());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void closeStreams() {
        Socket s;
        BufferedReader i;
        PrintWriter o;
        synchronized (this) {
            s = socket; i = in; o = out;
        }
        try { if (s != null && !s.isClosed()) s.close(); } catch (IOException e) {}
        try { if (i != null) i.close(); } catch (IOException e) {}
        try { if (o != null) o.close(); } catch (Exception e) {}
    }

    public boolean isConnected() {
        Socket s = socket;
        return connected && s != null && !s.isClosed();
    }

    public long getLastPongTime() {
        return lastPongTime;
    }
}
