package broker;

/**
 * 消息实体类
 * 包含 topic（主题）、payload（消息体，JSON字符串）、timestamp（时间戳）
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
     * 序列化为 JSON 字符串（简易实现，无外部依赖）
     */
    public String toJson() {
        return "{\"topic\":\"" + escape(topic)
                + "\",\"payload\":" + payload
                + ",\"timestamp\":" + timestamp + "}";
    }

    /**
     * 序列化为适合网络传输的单行格式
     */
    public String toWireFormat() {
        return toJson();
    }

    /**
     * 从 JSON 字符串反序列化
     */
    public static Message fromJson(String json) {
        String topic = extractValue(json, "topic");
        String payload = extractJsonValue(json, "payload");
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

    private static String extractJsonValue(String json, String key) {
        String searchKey = "\"" + key + "\":";
        int start = json.indexOf(searchKey);
        if (start == -1) return "{}";
        start += searchKey.length();
        while (start < json.length() && json.charAt(start) == ' ') start++;
        if (start < json.length() && json.charAt(start) == '{') {
            int depth = 1, end = start + 1;
            while (end < json.length() && depth > 0) {
                char c = json.charAt(end);
                if (c == '{') depth++;
                else if (c == '}') depth--;
                end++;
            }
            return json.substring(start, end);
        }
        return extractValue(json, key);
    }

    private static String escape(String s) {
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
