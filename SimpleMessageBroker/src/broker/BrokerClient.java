package broker;

import java.io.*;
import java.net.Socket;
import java.util.concurrent.*;

/**
 * 消息中间件客户端 API
 *
 * 功能：
 * - 连接到 Broker（Socket 通信）
 * - 订阅/取消订阅主题
 * - 发布消息到指定主题
 * - 通过 onEvent 回调接口接收消息
 *
 * 线程模型：
 * - 后台 reader 线程是唯一从 Socket 读取数据的线程
 * - MESSAGE 行 → 触发 listener.onEvent() 异步回调
 * - OK/ERROR 行 → 放入 responseQueue 供 subscribe/publish 等同步方法获取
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

    private Socket socket;
    private PrintWriter out;
    private BufferedReader in;
    private Thread readerThread;
    private ScheduledExecutorService heartbeatExecutor;
    private volatile boolean connected = false;
    private volatile long lastPongTime;

    /** 同步响应队列：后台 reader 线程将 OK/ERROR 行放入此队列 */
    private final BlockingQueue<String> responseQueue = new LinkedBlockingQueue<>();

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
    }

    /**
     * 连接到 Broker
     */
    public void connect() throws IOException {
        socket = new Socket(host, port);
        out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), "UTF-8"), true);
        in = new BufferedReader(new InputStreamReader(socket.getInputStream(), "UTF-8"));
        connected = true;
        lastPongTime = System.currentTimeMillis();

        // 启动后台读取线程，唯一从 Socket 读取数据的线程
        readerThread = new Thread(this::readMessages, clientId + "-Reader");
        readerThread.setDaemon(true);
        readerThread.start();

        startHeartbeat();
        System.out.println("[" + clientId + "] 已连接到 Broker " + host + ":" + port);
    }

    /**
     * 订阅主题
     */
    public void subscribe(String topic) throws IOException {
        sendCommand("SUBSCRIBE " + topic);
        String response = waitResponse();
        System.out.println("[" + clientId + "] 订阅主题 [" + topic + "] → " + response);
    }

    /**
     * 取消订阅主题
     */
    public void unsubscribe(String topic) throws IOException {
        sendCommand("UNSUBSCRIBE " + topic);
        String response = waitResponse();
        System.out.println("[" + clientId + "] 取消订阅 [" + topic + "] → " + response);
    }

    /**
     * 发布消息到指定主题
     * @param topic   主题
     * @param payload 消息体（JSON 字符串）
     */
    public void publish(String topic, String payload) throws IOException {
        sendCommand("PUBLISH " + topic + " " + payload);
        String response = waitResponse();
        System.out.println("[" + clientId + "] 发布消息 → topic=[" + topic + "], 响应: " + response);
    }

    /**
     * 断开连接
     */
    public void disconnect() {
        connected = false;
        if (heartbeatExecutor != null) heartbeatExecutor.shutdownNow();
        try { sendCommand("QUIT"); } catch (Exception e) {}
        if (readerThread != null) readerThread.interrupt();
        try { if (socket != null && !socket.isClosed()) socket.close(); } catch (IOException e) {}
        try { if (in != null) in.close(); } catch (IOException e) {}
        try { if (out != null) out.close(); } catch (Exception e) {}
        System.out.println("[" + clientId + "] 已断开连接");
    }

    // ---- 内部方法 ----

    private synchronized void sendCommand(String cmd) {
        if (out == null) {
            throw new IllegalStateException("客户端尚未连接");
        }
        out.println(cmd);
        out.flush();
    }

    private void startHeartbeat() {
        heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, clientId + "-Heartbeat");
            thread.setDaemon(true);
            return thread;
        });
        heartbeatExecutor.scheduleAtFixedRate(() -> {
            if (connected) {
                try {
                    sendCommand("PING");
                } catch (Exception e) {
                    connected = false;
                }
            }
        }, heartbeatIntervalMs, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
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
     * 后台线程：唯一读取 Broker 响应的线程
     * - MESSAGE 行 → 触发 listener.onEvent() 回调
     * - 其他行（OK/ERROR）→ 放入 responseQueue 供同步方法消费
     */
    private void readMessages() {
        try {
            String line;
            while (connected && (line = in.readLine()) != null) {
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
            if (connected) {
                System.err.println("[" + clientId + "] 读取消息异常: " + e.getMessage());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public boolean isConnected() {
        return connected && socket != null && !socket.isClosed();
    }

    public long getLastPongTime() {
        return lastPongTime;
    }
}
