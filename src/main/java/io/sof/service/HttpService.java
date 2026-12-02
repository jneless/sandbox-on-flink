package io.sof.service;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.sof.spec.Specs.SpecException;
import io.sof.trial.Json;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * The YAML service over HTTP:
 *
 * <pre>
 *   POST /v1/runs          body: benchmark YAML      -> 202 {run_id, trials, concurrency, sink_path}
 *   GET  /v1/runs/{run_id}                           -> 200 {state, trials_total, executions_by_status, ...}
 *   GET  /v1/runs                                    -> 200 {runs: [...]}
 * </pre>
 */
public class HttpService {
    private final RunService runs;
    private final Path baseDir;

    public HttpService(RunService runs, Path baseDir) {
        this.runs = runs;
        this.baseDir = baseDir;
    }

    public HttpServer start(int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.createContext("/v1/runs", this::handle);
        server.setExecutor(Executors.newFixedThreadPool(4));
        server.start();
        return server;
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath().replaceAll("/+$", "");
            if ("POST".equals(method) && path.equals("/v1/runs")) {
                String yaml = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                RunService.Run run = runs.submit(yaml, baseDir);
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("run_id", run.plan.runId);
                body.put("trials", run.plan.trials.size());
                body.put("concurrency", run.plan.parallelism);
                body.put("sink_path", run.plan.sinkPath.toString());
                send(exchange, 202, body);
            } else if ("GET".equals(method) && path.equals("/v1/runs")) {
                send(exchange, 200, Map.of("runs", runs.runIds()));
            } else if ("GET".equals(method) && path.startsWith("/v1/runs/")) {
                Map<String, Object> status = runs.status(path.substring("/v1/runs/".length()));
                if (status == null) {
                    send(exchange, 404, Map.of("error", "unknown run"));
                } else {
                    send(exchange, 200, status);
                }
            } else {
                send(exchange, 405, Map.of("error", "unsupported request"));
            }
        } catch (SpecException e) {
            send(exchange, 400, Map.of("error", e.getMessage()));
        } catch (RunService.PlatformUnavailableException e) {
            send(exchange, 503, Map.of("error", e.getMessage()));
        } catch (Exception e) {
            send(exchange, 500, Map.of("error", String.valueOf(e)));
        }
    }

    private static void send(HttpExchange exchange, int code, Object body) throws IOException {
        byte[] bytes = Json.MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(code, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
