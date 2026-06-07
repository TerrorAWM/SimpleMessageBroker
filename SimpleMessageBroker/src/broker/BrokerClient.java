package broker;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/** 消息中间件客户端 API。 */
public class BrokerClient {

    public interface MessageListener {
        void onEvent(Message message);
    }

    private static final long RESPONSE_TIMEOUT_SECONDS = 10;

    private final String clientId;
    private final String host;
    private final int port;
    private final MessageListener listener;
    private final long heartbeatIntervalMs;
    private final int maxReconnectAttempts;
    private final long reconnectDelayMs;
    private final long deadConnectionTimeoutMs;

    private volatile Socket socket;
    private volatile BufferedWriter out;
    private volatile BufferedReader in;
    private volatile ScheduledExecutorService heartbeatExecutor;
    private volatile boolean connected;
    private volatile boolean reconnecting;
    private volatile long lastPongTime;

    private final Set<String> subscriptions = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<Long, CompletableFuture<String>> pendingResponses =
            new ConcurrentHashMap<>();
    private final AtomicLong requestIds = new AtomicLong();
    private final Object connectionLock = new Object();
    private final Object writeLock = new Object();

    public BrokerClient(String clientId, String host, int port, MessageListener listener) {
        this(clientId, host, port, listener, 3000);
    }

    public BrokerClient(String clientId, String host, int port, MessageListener listener,
                        long heartbeatIntervalMs) {
        this(clientId, host, port, listener, heartbeatIntervalMs, 5);
    }

    public BrokerClient(String clientId, String host, int port, MessageListener listener,
                        long heartbeatIntervalMs, int maxReconnectAttempts) {
        if (heartbeatIntervalMs <= 0) {
            throw new IllegalArgumentException("heartbeatIntervalMs must be > 0");
        }
        if (maxReconnectAttempts < 0) {
            throw new IllegalArgumentException("maxReconnectAttempts must be >= 0");
        }
        this.clientId = clientId;
        this.host = host;
        this.port = port;
        this.listener = listener;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.deadConnectionTimeoutMs = heartbeatIntervalMs * 5;
        this.maxReconnectAttempts = maxReconnectAttempts;
        this.reconnectDelayMs = heartbeatIntervalMs;
    }

    public void connect() throws IOException {
        synchronized (connectionLock) {
            if (connected && isSocketUsable(socket)) return;
            connected = true;
            try {
                openSocket();
            } catch (IOException e) {
                connected = false;
                throw e;
            }
            startHeartbeat();
        }
        System.out.println("[" + clientId + "] 已连接到 Broker " + host + ":" + port);
    }

    private void openSocket() throws IOException {
        Socket newSocket = new Socket(host, port);
        BufferedWriter newOut = new BufferedWriter(
                new OutputStreamWriter(newSocket.getOutputStream(), StandardCharsets.UTF_8));
        BufferedReader newIn = new BufferedReader(
                new InputStreamReader(newSocket.getInputStream(), StandardCharsets.UTF_8));
        synchronized (connectionLock) {
            socket = newSocket;
            out = newOut;
            in = newIn;
            lastPongTime = System.currentTimeMillis();
            Thread thread = new Thread(() -> readMessages(newSocket, newIn), clientId + "-Reader");
            thread.setDaemon(true);
            thread.start();
        }
    }

    public void subscribe(String topic) throws IOException {
        validateTopic(topic);
        String response = sendAndWait("SUBSCRIBE " + topic);
        requireOk(response, "订阅失败");
        subscriptions.add(topic);
        System.out.println("[" + clientId + "] 订阅主题 [" + topic + "] → " + response);
    }

    public void unsubscribe(String topic) throws IOException {
        validateTopic(topic);
        String response = sendAndWait("UNSUBSCRIBE " + topic);
        requireOk(response, "取消订阅失败");
        subscriptions.remove(topic);
        System.out.println("[" + clientId + "] 取消订阅 [" + topic + "] → " + response);
    }

    public void publish(String topic, String payload) throws IOException {
        validateTopic(topic);
        String response = sendAndWait("PUBLISH64 " + topic + " " + encodePayload(payload));
        requireOk(response, "发布失败");
        System.out.println("[" + clientId + "] 发布消息 → topic=[" + topic + "], 响应: " + response);
    }

    public void publishNoWait(String topic, String payload) throws IOException {
        validateTopic(topic);
        sendLine("PUB64 " + topic + " " + encodePayload(payload));
    }

    public void disconnect() {
        connected = false;
        reconnecting = false;
        ScheduledExecutorService executor = heartbeatExecutor;
        if (executor != null) executor.shutdownNow();
        try { sendLine("QUIT"); } catch (IOException ignored) {}
        closeCurrentConnection();
        failPending(new IOException("客户端已断开连接"));
        System.out.println("[" + clientId + "] 已断开连接");
    }

    private String sendAndWait(String command) throws IOException {
        ensureConnected();
        long requestId = requestIds.incrementAndGet();
        CompletableFuture<String> future = new CompletableFuture<>();
        pendingResponses.put(requestId, future);
        try {
            sendLine("REQ " + requestId + " " + command);
            return future.get(RESPONSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new IOException("等待 Broker 响应超时: " + command, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("等待 Broker 响应时被中断", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException) throw (IOException) cause;
            throw new IOException("Broker 请求失败", cause);
        } finally {
            pendingResponses.remove(requestId);
        }
    }

    private void sendLine(String line) throws IOException {
        ensureConnected();
        synchronized (writeLock) {
            BufferedWriter writer = out;
            Socket currentSocket = socket;
            if (writer == null || !isSocketUsable(currentSocket)) {
                throw new IOException("客户端未连接到 Broker");
            }
            try {
                writer.write(line);
                writer.newLine();
                writer.flush();
            } catch (IOException e) {
                handleConnectionLoss(currentSocket, e);
                throw e;
            }
        }
    }

    private void startHeartbeat() {
        if (heartbeatExecutor != null && !heartbeatExecutor.isShutdown()) return;
        heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, clientId + "-Heartbeat");
            thread.setDaemon(true);
            return thread;
        });
        heartbeatExecutor.scheduleWithFixedDelay(() -> {
            if (!connected || reconnecting) return;
            try {
                sendLine("PING");
            } catch (IOException ignored) {
                return;
            }
            if (System.currentTimeMillis() - lastPongTime > deadConnectionTimeoutMs) {
                handleConnectionLoss(socket, new IOException("连续多个心跳周期未收到 PONG"));
            }
        }, heartbeatIntervalMs, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    private void handleConnectionLoss(Socket failedSocket, IOException cause) {
        if (!connected) return;
        synchronized (connectionLock) {
            if (failedSocket != socket || !connected) return;
            if (reconnecting) {
                closeConnection(failedSocket, in, out);
                socket = null;
                in = null;
                out = null;
                failPending(cause);
                return;
            }
            reconnecting = true;
            closeConnection(failedSocket, in, out);
            socket = null;
            in = null;
            out = null;
            failPending(cause);
        }
        Thread reconnectThread = new Thread(this::attemptReconnect, clientId + "-Reconnect");
        reconnectThread.setDaemon(true);
        reconnectThread.start();
    }

    private void attemptReconnect() {
        System.out.println("[" + clientId + "] 检测到连接异常，开始重连...");
        try {
            for (int attempt = 1; connected && attempt <= maxReconnectAttempts; attempt++) {
                try {
                    openSocket();
                    for (String topic : subscriptions) {
                        String response = sendAndWait("SUBSCRIBE " + topic);
                        requireOk(response, "恢复订阅失败");
                    }
                    System.out.println("[" + clientId + "] 重连成功（第 " + attempt + " 次尝试），已恢复 "
                            + subscriptions.size() + " 个订阅");
                    return;
                } catch (IOException e) {
                    closeCurrentConnection();
                    System.err.println("[" + clientId + "] 第 " + attempt + " 次重连失败: " + e.getMessage());
                    if (attempt < maxReconnectAttempts && connected) {
                        try {
                            Thread.sleep(reconnectDelayMs);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                }
            }
            if (connected) {
                connected = false;
                System.err.println("[" + clientId + "] 重连失败，已放弃");
            }
        } finally {
            reconnecting = false;
        }
    }

    private void readMessages(Socket sourceSocket, BufferedReader reader) {
        try {
            String line;
            while (connected && sourceSocket == socket && (line = reader.readLine()) != null) {
                if (line.startsWith("MESSAGE ")) {
                    try {
                        Message message = Message.fromJson(line.substring(8));
                        if (listener != null) listener.onEvent(message);
                    } catch (Exception e) {
                        System.err.println("[" + clientId + "] 解析消息失败: " + e.getMessage());
                    }
                } else if (line.equals("PONG")) {
                    lastPongTime = System.currentTimeMillis();
                } else if (line.startsWith("RES ")) {
                    completeResponse(line);
                } else {
                    System.err.println("[" + clientId + "] 收到无法匹配的响应: " + line);
                }
            }
            if (connected && sourceSocket == socket) {
                handleConnectionLoss(sourceSocket, new EOFException("Broker 已关闭连接"));
            }
        } catch (IOException e) {
            if (connected && sourceSocket == socket) handleConnectionLoss(sourceSocket, e);
        }
    }

    private void completeResponse(String line) {
        int separator = line.indexOf(' ', 4);
        if (separator < 0) return;
        try {
            long requestId = Long.parseLong(line.substring(4, separator));
            CompletableFuture<String> future = pendingResponses.get(requestId);
            if (future != null) future.complete(line.substring(separator + 1));
        } catch (NumberFormatException ignored) {
            System.err.println("[" + clientId + "] 收到非法响应: " + line);
        }
    }

    private void closeCurrentConnection() {
        synchronized (connectionLock) {
            Socket oldSocket = socket;
            BufferedReader oldIn = in;
            BufferedWriter oldOut = out;
            socket = null;
            in = null;
            out = null;
            closeConnection(oldSocket, oldIn, oldOut);
        }
    }

    private static void closeConnection(Socket socket, BufferedReader reader, BufferedWriter writer) {
        try { if (socket != null) socket.close(); } catch (IOException ignored) {}
        try { if (reader != null) reader.close(); } catch (IOException ignored) {}
        try { if (writer != null) writer.close(); } catch (IOException ignored) {}
    }

    private void failPending(IOException error) {
        for (CompletableFuture<String> future : pendingResponses.values()) {
            future.completeExceptionally(error);
        }
        pendingResponses.clear();
    }

    private void ensureConnected() throws IOException {
        if (!connected) throw new IOException("客户端尚未连接");
    }

    private static boolean isSocketUsable(Socket socket) {
        return socket != null && socket.isConnected() && !socket.isClosed();
    }

    private static void validateTopic(String topic) {
        if (topic == null || topic.isEmpty() || topic.chars().anyMatch(Character::isWhitespace)) {
            throw new IllegalArgumentException("topic 不能为空且不能包含空白字符");
        }
    }

    private static String encodePayload(String payload) {
        return Base64.getEncoder().encodeToString(
                (payload == null ? "" : payload).getBytes(StandardCharsets.UTF_8));
    }

    private static void requireOk(String response, String action) throws IOException {
        if (response == null || !response.startsWith("OK ")) {
            throw new IOException(action + ": " + response);
        }
    }

    public boolean isConnected() {
        return connected && isSocketUsable(socket);
    }

    public long getLastPongTime() {
        return lastPongTime;
    }
}
