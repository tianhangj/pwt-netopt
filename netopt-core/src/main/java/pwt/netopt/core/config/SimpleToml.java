package pwt.netopt.core.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 零反射、GraalVM Native Image 友好的极简 TOML 解析与读取器。
 * 支持：{@code [section]}、注释 {@code #}、字符串、整数、布尔值、字符串数组（单行/多行）。
 */
public final class SimpleToml {
    private final Map<String, String> values;

    private SimpleToml(Map<String, String> values) {
        this.values = values;
    }

    public static SimpleToml parse(String content) {
        Map<String, String> map = new LinkedHashMap<>();
        String section = "";
        String[] lines = content.split("\\r?\\n");
        for (int i = 0; i < lines.length; i++) {
            String line = stripComment(lines[i]).trim();
            if (line.isEmpty()) {
                continue;
            }
            if (line.startsWith("[") && line.endsWith("]")) {
                section = line.substring(1, line.length() - 1).trim();
                continue;
            }
            int eq = line.indexOf('=');
            if (eq <= 0) {
                continue;
            }
            String key = line.substring(0, eq).trim();
            String value = line.substring(eq + 1).trim();
            // 多行数组收集
            if (value.startsWith("[") && !value.endsWith("]")) {
                StringBuilder sb = new StringBuilder(value);
                while (i + 1 < lines.length) {
                    i++;
                    String next = stripComment(lines[i]).trim();
                    sb.append(' ').append(next);
                    if (next.endsWith("]")) {
                        break;
                    }
                }
                value = sb.toString();
            }
            String fullKey = section.isEmpty() ? key : section + "." + key;
            map.put(fullKey, value);
        }
        return new SimpleToml(map);
    }

    public static SimpleToml loadOrCreate(Path path, String defaultContent) throws IOException {
        if (!Files.exists(path)) {
            if (path.getParent() != null) {
                Files.createDirectories(path.getParent());
            }
            Files.writeString(path, defaultContent, StandardCharsets.UTF_8);
            return parse(defaultContent);
        }
        return parse(Files.readString(path, StandardCharsets.UTF_8));
    }

    public String getString(String key, String fallback) {
        String raw = values.get(key);
        if (raw == null) {
            return fallback;
        }
        return unquote(raw);
    }

    public int getInt(String key, int fallback) {
        String raw = values.get(key);
        if (raw == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(raw.replace("_", "").trim());
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }

    public boolean getBoolean(String key, boolean fallback) {
        String raw = values.get(key);
        if (raw == null) {
            return fallback;
        }
        if (raw.equalsIgnoreCase("true")) return true;
        if (raw.equalsIgnoreCase("false")) return false;
        return fallback;
    }

    public List<String> getStringList(String key) {
        String raw = values.get(key);
        if (raw == null) {
            return Collections.emptyList();
        }
        String trimmed = raw.trim();
        if (!trimmed.startsWith("[") || !trimmed.endsWith("]")) {
            return Collections.emptyList();
        }
        String inner = trimmed.substring(1, trimmed.length() - 1).trim();
        if (inner.isEmpty()) {
            return Collections.emptyList();
        }
        List<String> out = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuote = false;
        char quoteChar = 0;
        boolean escaped = false;
        for (int i = 0; i < inner.length(); i++) {
            char c = inner.charAt(i);
            if (escaped) {
                current.append(c);
                escaped = false;
            } else if (c == '\\' && inQuote && quoteChar == '"') {
                escaped = true;
            } else if (inQuote) {
                if (c == quoteChar) {
                    inQuote = false;
                } else {
                    current.append(c);
                }
            } else if (c == '"' || c == '\'') {
                inQuote = true;
                quoteChar = c;
            } else if (c == ',') {
                String item = current.toString().trim();
                if (!item.isEmpty()) {
                    out.add(item);
                }
                current.setLength(0);
            } else {
                current.append(c);
            }
        }
        String last = current.toString().trim();
        if (!last.isEmpty()) {
            out.add(last);
        }
        return out;
    }

    private static String unquote(String raw) {
        String s = raw.trim();
        if (s.length() >= 2 && ((s.startsWith("\"") && s.endsWith("\"")) || (s.startsWith("'") && s.endsWith("'")))) {
            s = s.substring(1, s.length() - 1);
            return s.replace("\\\"", "\"").replace("\\\\", "\\");
        }
        return s;
    }

    private static String stripComment(String line) {
        boolean inQuote = false;
        char quoteChar = 0;
        boolean escaped = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (escaped) {
                escaped = false;
                continue;
            }
            if (inQuote) {
                if (c == '\\' && quoteChar == '"') {
                    escaped = true;
                } else if (c == quoteChar) {
                    inQuote = false;
                }
            } else {
                if (c == '"' || c == '\'') {
                    inQuote = true;
                    quoteChar = c;
                } else if (c == '#') {
                    return line.substring(0, i);
                }
            }
        }
        return line;
    }

    public static String formatStringList(List<String> items) {
        if (items.isEmpty()) {
            return "[]";
        }
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < items.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append('"').append(items.get(i).replace("\\", "\\\\").replace("\"", "\\\"")).append('"');
        }
        sb.append(']');
        return sb.toString();
    }
}
