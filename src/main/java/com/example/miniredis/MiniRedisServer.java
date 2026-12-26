package com.example.miniredis;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

public final class MiniRedisServer {
    private static final int DEFAULT_PORT = 6379;
    private final int port;
    private final ConcurrentMap<String, Entry> store = new ConcurrentHashMap<>();
    private final ExecutorService clients = Executors.newCachedThreadPool();

    private record Entry(String value, long expiresAtMillis) {
        boolean expired() { return expiresAtMillis > 0 && System.currentTimeMillis() >= expiresAtMillis; }
    }

    public MiniRedisServer(int port) { this.port = port; }

    public void start() throws IOException {
        try (ServerSocket server = new ServerSocket(port)) {
            System.out.println("MiniRedis listening on port " + port);
            while (true) {
                Socket socket = server.accept();
                clients.submit(() -> handleClient(socket));
            }
        } finally {
            clients.shutdown();
        }
    }

    private void handleClient(Socket socket) {
        try (socket;
             InputStream in = new BufferedInputStream(socket.getInputStream());
             OutputStream out = new BufferedOutputStream(socket.getOutputStream())) {
            while (!socket.isClosed()) {
                List<String> command = readCommand(in);
                if (command == null) return;
                String response;
                try {
                    response = execute(command);
                } catch (IllegalArgumentException ex) {
                    response = error("ERR " + ex.getMessage());
                } catch (Exception ex) {
                    response = error("ERR internal server error");
                }
                out.write(response.getBytes(StandardCharsets.UTF_8));
                out.flush();
            }
        } catch (IOException ignored) {
            // Client disconnected.
        }
    }

    // Reads a RESP2 array of bulk strings, as sent by redis-cli.
    private List<String> readCommand(InputStream in) throws IOException {
        int first = in.read();
        if (first == -1) return null;
        if (first != '*') throw new IOException("Expected RESP array");
        String countLine = readLine(in);
        int count = Integer.parseInt(countLine);
        if (count < 1 || count > 1000) throw new IOException("Invalid argument count");
        List<String> args = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (in.read() != '$') throw new IOException("Expected bulk string");
            int length = Integer.parseInt(readLine(in));
            if (length < 0 || length > 1_000_000) throw new IOException("Invalid bulk length");
            byte[] data = in.readNBytes(length);
            if (data.length != length || in.read() != '\r' || in.read() != '\n')
                throw new EOFException("Incomplete bulk string");
            args.add(new String(data, StandardCharsets.UTF_8));
        }
        return args;
    }

    private String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        int previous = -1, current;
        while ((current = in.read()) != -1) {
            if (previous == '\r' && current == '\n') {
                byte[] line = bytes.toByteArray();
                return new String(line, 0, Math.max(0, line.length - 1), StandardCharsets.UTF_8);
            }
            bytes.write(current);
            previous = current;
        }
        throw new EOFException("Unexpected end of stream");
    }

    private String execute(List<String> args) {
        if (args.isEmpty()) return error("ERR empty command");
        String command = args.get(0).toUpperCase(Locale.ROOT);
        return switch (command) {
            case "PING" -> {
                require(args, 1, 2);
                yield args.size() == 2 ? bulk(args.get(1)) : simple("PONG");
            }
            case "SET" -> set(args);
            case "GET" -> get(args);
            case "DEL" -> del(args);
            case "EXISTS" -> exists(args);
            case "EXPIRE" -> expire(args);
            case "TTL" -> ttl(args);
            default -> error("ERR unknown command '" + args.get(0) + "'");
        };
    }

    private String set(List<String> a) {
        if (a.size() != 3 && a.size() != 5) return error("ERR wrong number of arguments for SET");
        long expiry = 0;
        if (a.size() == 5) {
            if (!a.get(3).equalsIgnoreCase("EX")) return error("ERR only the EX option is supported");
            long seconds;
            try { seconds = Long.parseLong(a.get(4)); }
            catch (NumberFormatException e) { return error("ERR invalid expire time"); }
            if (seconds <= 0) return error("ERR invalid expire time");
            expiry = System.currentTimeMillis() + seconds * 1000;
        }
        store.put(a.get(1), new Entry(a.get(2), expiry));
        return simple("OK");
    }

    private String get(List<String> a) {
        if (a.size() != 2) return error("ERR wrong number of arguments for GET");
        Entry e = liveEntry(a.get(1));
        return e == null ? "$-1\\r\\n" : bulk(e.value());
    }

    private String del(List<String> a) {
        if (a.size() < 2) return error("ERR wrong number of arguments for DEL");
        long removed = 0;
        for (int i = 1; i < a.size(); i++) if (store.remove(a.get(i)) != null) removed++;
        return integer(removed);
    }

    private String exists(List<String> a) {
        if (a.size() < 2) return error("ERR wrong number of arguments for EXISTS");
        long found = 0;
        for (int i = 1; i < a.size(); i++) if (liveEntry(a.get(i)) != null) found++;
        return integer(found);
    }

    private String expire(List<String> a) {
        if (a.size() != 3) return error("ERR wrong number of arguments for EXPIRE");
        long seconds;
        try { seconds = Long.parseLong(a.get(2)); }
        catch (NumberFormatException e) { return error("ERR value is not an integer or out of range"); }
        Entry current = liveEntry(a.get(1));
        if (current == null) return integer(0);
        if (seconds <= 0) store.remove(a.get(1));
        else store.put(a.get(1), new Entry(current.value(), System.currentTimeMillis() + seconds * 1000));
        return integer(1);
    }

    private String ttl(List<String> a) {
        if (a.size() != 2) return error("ERR wrong number of arguments for TTL");
        Entry e = liveEntry(a.get(1));
        if (e == null) return integer(-2);
        if (e.expiresAtMillis() == 0) return integer(-1);
        return integer(Math.max(0, (e.expiresAtMillis() - System.currentTimeMillis()) / 1000));
    }

    private Entry liveEntry(String key) {
        Entry e = store.get(key);
        if (e != null && e.expired()) { store.remove(key, e); return null; }
        return e;
    }

    private void require(List<String> a, int min, int max) {
        if (a.size() < min || a.size() > max) throw new IllegalArgumentException("wrong number of arguments");
    }
    private String simple(String s) { return "+" + s + "\r\n"; }
    private String error(String s) { return "-" + s + "\r\n"; }
    private String integer(long n) { return ":" + n + "\r\n"; }
    private String bulk(String s) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        return "$" + b.length + "\r\n" + s + "\r\n";
    }

    public static void main(String[] args) throws IOException {
        int port = args.length == 0 ? DEFAULT_PORT : Integer.parseInt(args[0]);
        new MiniRedisServer(port).start();
    }
}
