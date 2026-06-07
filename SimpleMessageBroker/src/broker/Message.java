package broker;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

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
     * payload 使用 Base64 编码后放入 JSON，保证换行、引号、反斜杠和首尾空格
     * 都能在单行协议中无损传输。
     */
    public String toJson() {
        return "{\"topic\":\"" + escape(topic)
                + "\",\"payloadBase64\":\"" + Base64.getEncoder().encodeToString(
                        (payload == null ? "" : payload).getBytes(StandardCharsets.UTF_8))
                + "\",\"timestamp\":" + timestamp + "}";
    }

    /**
     * 序列化为适合网络传输的单行格式
     */
    public String toWireFormat() {
        return toJson();
    }

    /**
     * 从 JSON 字符串反序列化。
     */
    public static Message fromJson(String json) {
        String topic = extractValue(json, "topic");
        String payloadBase64 = extractValue(json, "payloadBase64");
        String payload = new String(Base64.getDecoder().decode(payloadBase64), StandardCharsets.UTF_8);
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
        StringBuilder result = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c != '\\' || i + 1 >= s.length()) {
                result.append(c);
                continue;
            }
            char escaped = s.charAt(++i);
            if (escaped == 'n') result.append('\n');
            else if (escaped == 'r') result.append('\r');
            else if (escaped == 't') result.append('\t');
            else result.append(escaped);
        }
        return result.toString();
    }

    @Override
    public String toString() {
        return "Message[topic=" + topic + ", payload=" + payload + ", timestamp=" + timestamp + "]";
    }
}
