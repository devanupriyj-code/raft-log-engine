package com.raftlog.broker;

import com.raftlog.raft.NotLeaderException;
import com.raftlog.raft.RaftNode;
import com.raftlog.storage.LogEntry;
import com.raftlog.storage.RecordCodec;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Lightweight zero-dependency HTTP server exposing client append, read, status, and health
 * endpoints on top of {@link LogBroker} and {@link RaftNode}.
 *
 * <ul>
 *   <li>{@code GET /health} — liveness &amp; cluster role JSON</li>
 *   <li>{@code GET /status} — detailed Raft state JSON</li>
 *   <li>{@code POST /append} — appends raw body bytes to the Raft cluster</li>
 *   <li>{@code GET /read/{offset}} — reads committed payload bytes at 1-based {@code offset}</li>
 * </ul>
 */
public final class RaftHttpServer implements AutoCloseable {

    private static final Duration APPEND_TIMEOUT = Duration.ofSeconds(5);

    private final HttpServer server;
    private final ExecutorService executor;
    private final RaftNode raftNode;
    private final LogBroker broker;
    private final int maxPayloadBytes;
    private volatile boolean closed;

    private RaftHttpServer(
            HttpServer server,
            ExecutorService executor,
            RaftNode raftNode,
            LogBroker broker,
            int maxPayloadBytes) {
        this.server = server;
        this.executor = executor;
        this.raftNode = raftNode;
        this.broker = broker;
        this.maxPayloadBytes = maxPayloadBytes;
    }

    /**
     * Starts an HTTP server bound to {@code port} (pass {@code 0} for an ephemeral port) with
     * the default maximum append payload size ({@link RecordCodec#MAX_PAYLOAD_BYTES}).
     */
    public static RaftHttpServer start(int port, RaftNode raftNode, LogBroker broker) throws IOException {
        return start(port, raftNode, broker, RecordCodec.MAX_PAYLOAD_BYTES);
    }

    /**
     * Starts an HTTP server bound to {@code port} with an explicit maximum append payload limit.
     */
    public static RaftHttpServer start(
            int port, RaftNode raftNode, LogBroker broker, int maxPayloadBytes) throws IOException {
        Objects.requireNonNull(raftNode, "raftNode must not be null");
        Objects.requireNonNull(broker, "broker must not be null");
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port must be in [0, 65535], got: " + port);
        }
        if (maxPayloadBytes < 1 || maxPayloadBytes > RecordCodec.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException(
                    "maxPayloadBytes must be in [1, " + RecordCodec.MAX_PAYLOAD_BYTES + "], got: " + maxPayloadBytes);
        }

        HttpServer httpServer = HttpServer.create(new InetSocketAddress(port), 0);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        httpServer.setExecutor(pool);

        RaftHttpServer instance = new RaftHttpServer(httpServer, pool, raftNode, broker, maxPayloadBytes);
        httpServer.createContext("/health", safeHandle(instance::handleHealth));
        httpServer.createContext("/status", safeHandle(instance::handleStatus));
        httpServer.createContext("/append", safeHandle(instance::handleAppend));
        httpServer.createContext("/read/", safeHandle(instance::handleRead));
        httpServer.start();
        return instance;
    }

    public int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        server.stop(1);
        executor.shutdownNow();
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"METHOD_NOT_ALLOWED\"}");
            return;
        }
        String json = "{"
                + "\"status\":\"UP\","
                + "\"nodeId\":" + jsonString(raftNode.nodeId()) + ","
                + "\"role\":" + jsonString(raftNode.role().name()) + ","
                + "\"term\":" + raftNode.currentTerm() + ","
                + "\"leaderId\":" + jsonOptional(raftNode.leaderId()) + ","
                + "\"highWatermark\":" + broker.highWatermark()
                + "}";
        sendJson(exchange, 200, json);
    }

    private void handleStatus(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"METHOD_NOT_ALLOWED\"}");
            return;
        }
        String json = "{"
                + "\"nodeId\":" + jsonString(raftNode.nodeId()) + ","
                + "\"role\":" + jsonString(raftNode.role().name()) + ","
                + "\"term\":" + raftNode.currentTerm() + ","
                + "\"leaderId\":" + jsonOptional(raftNode.leaderId()) + ","
                + "\"commitIndex\":" + raftNode.commitIndex() + ","
                + "\"lastApplied\":" + raftNode.lastApplied() + ","
                + "\"lastLogIndex\":" + raftNode.lastLogIndex()
                + "}";
        sendJson(exchange, 200, json);
    }

    private void handleAppend(HttpExchange exchange) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"METHOD_NOT_ALLOWED\"}");
            return;
        }

        byte[] payload = readBoundedBytes(exchange.getRequestBody(), maxPayloadBytes);
        if (payload == null) {
            sendJson(exchange, 413, "{\"error\":\"PAYLOAD_TOO_LARGE\"}");
            return;
        }
        try {
            long offset = broker.append(payload)
                    .get(APPEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            sendJson(exchange, 200, "{\"offset\":" + offset + "}");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof NotLeaderException notLeader) {
                // Keep the 503 JSON hint even when the ID contains characters that cannot go in an HTTP header.
                notLeader.leaderHint()
                        .filter(hint -> hint.chars().allMatch(
                                ch -> ch == '\t' || (ch >= 0x20 && ch <= 0xFF && ch != 0x7F)))
                        .ifPresent(hint -> exchange.getResponseHeaders().set("X-Raft-Leader", hint));
                String json = "{\"error\":\"NOT_LEADER\",\"leaderHint\":"
                        + jsonOptional(notLeader.leaderHint()) + "}";
                sendJson(exchange, 503, json);
            } else if (cause instanceof IllegalStateException) {
                sendJson(exchange, 503, "{\"error\":\"SERVICE_UNAVAILABLE\"}");
            } else if (cause instanceof IllegalArgumentException) {
                sendJson(exchange, 400, "{\"error\":\"BAD_REQUEST\"}");
            } else {
                sendJson(exchange, 500, "{\"error\":\"INTERNAL_ERROR\"}");
            }
        } catch (TimeoutException e) {
            sendJson(exchange, 504, "{\"error\":\"COMMIT_TIMEOUT\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendJson(exchange, 503, "{\"error\":\"INTERRUPTED\"}");
        }
    }

    private void handleRead(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"METHOD_NOT_ALLOWED\"}");
            return;
        }

        String path = exchange.getRequestURI().getPath();
        String suffix = path.substring("/read/".length());
        long offset;
        try {
            offset = Long.parseLong(suffix);
            if (offset < 1) {
                sendJson(exchange, 400, "{\"error\":\"INVALID_OFFSET\"}");
                return;
            }
        } catch (NumberFormatException e) {
            sendJson(exchange, 400, "{\"error\":\"INVALID_OFFSET\"}");
            return;
        }

        Optional<LogEntry> found;
        if (isLinearizableRead(exchange.getRequestURI().getQuery())) {
            try {
                found = broker.readLinearizable(offset)
                        .get(APPEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof NotLeaderException notLeader) {
                    setLeaderHintHeader(exchange, notLeader);
                    String json = "{\"error\":\"NOT_LEADER\",\"leaderHint\":"
                            + jsonOptional(notLeader.leaderHint()) + "}";
                    sendJson(exchange, 503, json);
                } else if (cause instanceof IOException) {
                    sendJson(exchange, 503, "{\"error\":\"QUORUM_UNAVAILABLE\"}");
                } else if (cause instanceof IllegalStateException) {
                    sendJson(exchange, 503, "{\"error\":\"SERVICE_UNAVAILABLE\"}");
                } else if (cause instanceof IllegalArgumentException) {
                    sendJson(exchange, 400, "{\"error\":\"BAD_REQUEST\"}");
                } else {
                    sendJson(exchange, 500, "{\"error\":\"INTERNAL_ERROR\"}");
                }
                return;
            } catch (TimeoutException e) {
                sendJson(exchange, 504, "{\"error\":\"READ_TIMEOUT\"}");
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                sendJson(exchange, 503, "{\"error\":\"INTERRUPTED\"}");
                return;
            }
        } else {
            found = broker.read(offset);
        }

        if (found.isEmpty()) {
            sendJson(exchange, 404, "{\"error\":\"NOT_FOUND\"}");
            return;
        }

        LogEntry entry = found.get();
        byte[] payload = entry.payload();
        exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
        exchange.getResponseHeaders().set("X-Raft-Index", Long.toString(entry.index()));
        exchange.getResponseHeaders().set("X-Raft-Term", Long.toString(entry.term()));
        exchange.sendResponseHeaders(200, payload.length == 0 ? -1 : payload.length);
        if (payload.length > 0) {
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        } else {
            exchange.getResponseBody().close();
        }
    }

    private static boolean isLinearizableRead(String query) {
        if (query == null || query.isEmpty()) {
            return false;
        }
        for (String param : query.split("&")) {
            if ("consistency=linearizable".equalsIgnoreCase(param.trim())) {
                return true;
            }
        }
        return false;
    }

    private static void setLeaderHintHeader(HttpExchange exchange, NotLeaderException notLeader) {
        notLeader.leaderHint()
                .filter(hint -> hint.chars().allMatch(
                        ch -> ch == '\t' || (ch >= 0x20 && ch <= 0xFF && ch != 0x7F)))
                .ifPresent(hint -> exchange.getResponseHeaders().set("X-Raft-Leader", hint));
    }

    private static HttpHandler safeHandle(HttpHandler delegate) {
        return exchange -> {
            try {
                delegate.handle(exchange);
            } catch (IllegalStateException e) {
                sendErrorIfHeadersNotSent(exchange, 503, "{\"error\":\"SERVICE_UNAVAILABLE\"}");
            } catch (IllegalArgumentException e) {
                sendErrorIfHeadersNotSent(exchange, 400, "{\"error\":\"BAD_REQUEST\"}");
            } catch (RuntimeException e) {
                sendErrorIfHeadersNotSent(exchange, 500, "{\"error\":\"INTERNAL_ERROR\"}");
            } finally {
                exchange.close();
            }
        };
    }

    private static void sendErrorIfHeadersNotSent(
            HttpExchange exchange, int statusCode, String json) throws IOException {
        if (exchange.getResponseCode() == -1) {
            sendJson(exchange, statusCode, json);
        }
    }

    private static byte[] readBoundedBytes(InputStream input, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(maxBytes, 8192));
        byte[] chunk = new byte[8192];
        int total = 0;
        int read;
        while ((read = input.read(chunk)) != -1) {
            total += read;
            if (total > maxBytes) {
                return null;
            }
            out.write(chunk, 0, read);
        }
        return out.toByteArray();
    }

    private static void sendJson(HttpExchange exchange, int statusCode, String json) throws IOException {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(statusCode, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    private static String jsonOptional(Optional<String> value) {
        return value.map(RaftHttpServer::jsonString).orElse("null");
    }

    private static String jsonString(String value) {
        StringBuilder json = new StringBuilder(value.length() + 2).append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '"', '\\' -> json.append('\\').append(ch);
                case '\b' -> json.append("\\b");
                case '\f' -> json.append("\\f");
                case '\n' -> json.append("\\n");
                case '\r' -> json.append("\\r");
                case '\t' -> json.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        json.append("\\u").append(HexFormat.of().toHexDigits(ch));
                    } else {
                        json.append(ch);
                    }
                }
            }
        }
        return json.append('"').toString();
    }
}
