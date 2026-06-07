package broker;

/**
 * 消息实体类
 * 包含 topic（主题）、payload（消息体，任意字符串，通常为 JSON）、timestamp（时间戳）
 *
 * 说明：timestamp 表示 Broker 接收到该消息的时刻（消息进入中间件的时间），
 * 用于在中间件内部统计排队/分发耗时。若需要"发布者→订阅者"的完整端到端延迟，
 * 应由发布方在 payload 中自带发送时间戳（见 BookLendingDemo 的吞吐/延迟测试）。
 */
public class Message {
    private String topic;
    private String payload;
    private long timestamp;

    public Message(String topic, String payload) {
        this.topic = topic;
        this.payload = payload;
        this.timestamp = System.currentTimeMillis();
    }

    public Message(String topic, String payload, long timestamp) {
        this.topic = topic;
        this.payload = payload;
        this.timestamp = timestamp;
    }

    public String getTopic() {
        return topic;
    }

    public String getPayload() {
        return payload;
    }

    public long getTimestamp() {
        return timestamp;
    }

    /**
     * 序列化为 JSON 字符串（简易实现，无外部依赖）。
     * payload 作为不透明字符串处理，统一做转义后写入，避免 payload 为非 JSON
     * 文本（如普通字符串、含引号文本）时产生非法 JSON。
     */
    public String toJson() {
        return "{\"topic\":\"" + escape(topic)
                + "\",\"payload\":\"" + escape(payload)
                + "\",\"timestamp\":" + timestamp + "}";
    }

    /**
     * 序列化为适合网络传输的单行格式
     */
    public String toWireFormat() {
        return toJson();
    }

    /**
     * 从 JSON 字符串反序列化。payload 作为转义后的字符串读取并还原。
     */
    public static Message fromJson(String json) {
        String topic = extractValue(json, "topic");
        String payload = extractValue(json, "payload");
        long timestamp = Long.parseLong(extractValue(json, "timestamp"));
        return new Message(topic, payload, timestamp);
    }

    private static String extractValue(String json, String key) {
        String searchKey = "\"" + key + "\":";
        int start = json.indexOf(searchKey);
        if (start == -1) return "";
        start += searchKey.length();
        // 跳过空白
        while (start < json.length() && json.charAt(start) == ' ') start++;
        if (start < json.length() && json.charAt(start) == '"') {
            start++;
            int end = start;
            while (end < json.length() && json.charAt(end) != '"') {
                if (json.charAt(end) == '\\') end++; // 跳过转义字符
                end++;
            }
            return unescape(json.substring(start, end));
        } else {
            // 数字或布尔值
            int end = start;
            while (end < json.length() && ",}".indexOf(json.charAt(end)) == -1) end++;
            return json.substring(start, end).trim();
        }
    }

    private static String escape(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }

    private static String unescape(String s) {
        return s.replace("\\\"", "\"")
                .replace("\\\\", "\\")
                .replace("\\n", "\n")
                .replace("\\r", "\r")
                .replace("\\t", "\t");
    }

    @Override
    public String toString() {
        return "Message[topic=" + topic + ", payload=" + payload + ", timestamp=" + timestamp + "]";
    }
}
