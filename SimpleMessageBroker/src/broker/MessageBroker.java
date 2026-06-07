package broker;

import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;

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
    private ServerSocket serverSocket;
    private volatile boolean running = false;

    // 主题 → 订阅者集合（ConcurrentHashMap 保证线程安全）
    private final ConcurrentHashMap<String, Set<ClientHandler>> topicSubscribers = new ConcurrentHashMap<>();

    // 消息缓冲队列（BlockingQueue 实现生产者-消费者模式）
    private final LinkedBlockingQueue<Message> messageQueue = new LinkedBlockingQueue<>();

    private Thread acceptThread;
    private Thread dispatchThread;
    private Thread heartbeatMonitorThread;

    // 所有客户端连接的集合，用于清理
    private final Set<ClientHandler> allClients = ConcurrentHashMap.newKeySet();

    public MessageBroker(int port) {
        this(port, 15000, 3000);
    }

    public MessageBroker(int port, long heartbeatTimeoutMs, long heartbeatCheckIntervalMs) {
        this.port = port;
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
        this.heartbeatCheckIntervalMs = heartbeatCheckIntervalMs;
    }

    /**
     * 启动 Broker
     */
    public void start() throws IOException {
        serverSocket = new ServerSocket(port);
        running = true;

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
                handler.start();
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
                    for (ClientHandler sub : subscribers) {
                        try {
                            sub.sendMessage(wireMsg);
                        } catch (Exception e) {
                            System.err.println("[Broker] 发送消息给订阅者失败: " + e.getMessage());
                        }
                    }
                    System.out.println("[Broker] 消息已分发: topic=" + msg.getTopic()
                            + ", 订阅者数=" + subscribers.size());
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
    class ClientHandler extends Thread {
        private final Socket socket;
        private PrintWriter out;
        private BufferedReader in;
        private volatile long lastActivityTime = System.currentTimeMillis();

        public ClientHandler(Socket socket) {
            this.socket = socket;
            setDaemon(true);
        }

        @Override
        public void run() {
            try {
                in = new BufferedReader(new InputStreamReader(socket.getInputStream(), "UTF-8"));
                out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), "UTF-8"), true);

                String line;
                while ((line = in.readLine()) != null) {
                    lastActivityTime = System.currentTimeMillis();
                    line = line.trim();
                    if (line.isEmpty()) continue;

                    if (line.equals("PING")) {
                        out.println("PONG");

                    } else if (line.startsWith("SUBSCRIBE ")) {
                        String topic = line.substring(10).trim();
                        addSubscriber(topic, this);
                        out.println("OK SUBSCRIBED " + topic);

                    } else if (line.startsWith("UNSUBSCRIBE ")) {
                        String topic = line.substring(12).trim();
                        removeSubscriber(topic, this);
                        out.println("OK UNSUBSCRIBED " + topic);

                    } else if (line.startsWith("PUBLISH ")) {
                        // 格式: PUBLISH <topic> <json_payload>
                        String rest = line.substring(8).trim();
                        int spaceIdx = rest.indexOf(' ');
                        if (spaceIdx > 0) {
                            String topic = rest.substring(0, spaceIdx).trim();
                            String payload = rest.substring(spaceIdx + 1).trim();
                            Message msg = new Message(topic, payload);
                            messageQueue.put(msg);  // 放入消息队列
                            out.println("OK PUBLISHED " + topic);
                            System.out.println("[Broker] 收到发布消息: topic=" + topic);
                        } else {
                            out.println("ERROR 格式错误, 应为: PUBLISH <topic> <payload>");
                        }

                    } else if (line.startsWith("QUIT")) {
                        out.println("OK BYE");
                        break;

                    } else {
                        out.println("ERROR 未知命令: " + line);
                    }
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

        /**
         * 向该客户端发送消息（由分发线程调用）
         */
        public synchronized void sendMessage(String wireMsg) {
            if (out != null) {
                out.println("MESSAGE " + wireMsg);
                out.flush();
            }
        }

        public void closeConnection() {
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

    // ==================== 入口 ====================

    public static void main(String[] args) throws Exception {
        MessageBroker broker = new MessageBroker(9999);
        broker.start();

        // 等待回车键停止
        System.out.println("按回车键停止 Broker...");
        System.in.read();
        broker.stop();
    }
}
