package cis5550.jobs;

import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import cis5550.flame.FlameContext;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;

public class CrawlerFixed {

    public static void run(FlameContext ctx, String[] args) throws Exception{
        if (args == null || args.length != 1 || args[0] == null || args[0].isEmpty()) {
            ctx.output("ERROR: expected exactly one argument: <seedURL>\n");
            return;
        }
        String seedURL = Crawler.normalizeSeedURL(args[0]);
        if (seedURL == null){ctx.output("ERROR: seed URL is invalid or filtered\n"); return;}

        FlameRDD urlQueue = ctx.parallelize(List.of(seedURL));

        while (urlQueue.count() > 0){
            urlQueue = urlQueue.flatMap((String url) -> {
                HttpURLConnection head = null, get = null;
                try {
                    String key = Hasher.hash(url);
                    // Create KVS client inside lambda to avoid serialization issues
                    KVSClient kvs = new KVSClient("localhost:8000");

                    boolean seen;
                    try {
                        seen = (kvs.getRow("pt-crawl", key) != null);
                    } catch (Exception e) {
                        seen = false;
                    }
                    if (seen) return Collections.<String>emptyList();

                    String host;
                    try { host = new URL(url).getHost();} catch (Exception e) {return Collections.<String>emptyList();}

                    try {
                        URL u = new URL(url);
                        Crawler.ensureRobotsCached(kvs, u);
                        if (!Crawler.isAllowedByRobots(kvs, u, url)) {
                            return Collections.<String>emptyList();
                        }
                    }catch (Exception e) {}

                    long delayMs = Crawler.readCrawlDelayMsFromHostsOrDefault(kvs, host);
                    long lastTs = Crawler.readLastRequestTime(kvs, host);
                    long nowTs = System.currentTimeMillis();
                    long waitMs = delayMs - (nowTs - lastTs);
                    if (waitMs > 0) {
                        try{ Thread.sleep(waitMs);} catch (Exception e) {}
                    }
                    Crawler.touchHostLast(kvs, host, nowTs);

                    head = (HttpURLConnection) new URL(url).openConnection();
                    head.setRequestMethod("HEAD");
                    head.setInstanceFollowRedirects(false);
                    head.setRequestProperty("User-Agent", "cis5550-crawler");
                    head.setConnectTimeout(8000);
                    head.setReadTimeout(8000);
                    head.connect();
                    
                    int hCode = head.getResponseCode();
                    boolean storedMeta = false;
                    if (hCode == 301 || hCode == 302 || hCode == 303 || hCode == 307 || hCode == 308){
                        Row meta = new Row(key);
                        meta.put("url", url);
                        meta.put("responseCode", String.valueOf(hCode));
                        String locRaw = head.getHeaderField("Location");
                        if (locRaw != null) meta.put("location", locRaw);
                        kvs.putRow("pt-crawl", meta);
                        storedMeta = true;

                        if (locRaw != null && !locRaw.isEmpty()) {
                            String next = null;
                            try{
                                next = new URL(new URL(url), locRaw).toString();
                                String norm = Crawler.normalizeLink(url, next);
                                if (norm != null) next = norm;
                            } catch (Exception e) {}
                            if (next != null) return List.of(next);
                        }
                    }
                    
                    boolean allowGet = (hCode == 200);
                    String ctype = head.getContentType();
                    boolean looksHtml = (ctype != null && ctype.toLowerCase().contains("text/html"));

                    if (!(allowGet && looksHtml)) {
                        if (!storedMeta) {
                            Row meta = new Row(key);
                            meta.put("url", url);
                            meta.put("responseCode", String.valueOf(hCode));
                            if (ctype != null) meta.put("contentType", ctype);
                            kvs.putRow("pt-crawl", meta);
                            storedMeta = true;
                        }
                        return Collections.<String>emptyList();
                    }

                    get = (HttpURLConnection) new URL(url).openConnection();
                    get.setRequestMethod("GET");
                    get.setInstanceFollowRedirects(false);
                    get.setRequestProperty("User-Agent", "cis5550-crawler");
                    get.setConnectTimeout(8000);
                    get.setReadTimeout(8000);
                    get.connect();

                    int gCode = get.getResponseCode();
                    String gType = get.getContentType();
                    if (gCode == 200){
                        byte[] bytes = get.getInputStream().readAllBytes();
                        Charset charset = extractCharset(gType);
                        String body = new String(bytes, (charset != null) ? charset : StandardCharsets.UTF_8);

                        Row row = new Row(key);
                        row.put("url", url);
                        row.put("responseCode", Integer.toString(gCode));
                        if (gType != null) row.put("contentType", gType);
                        row.put("length", Integer.toString(bytes.length));
                        row.put("page", body);
                        kvs.putRow("pt-crawl", row);

                        List<String> rawlinks = Crawler.extractURLs(body);
                        ArrayList<String> normalized = new ArrayList<>();
                        for (String href : rawlinks) {
                            String norm = Crawler.normalizeLink(url, href);
                            if (norm != null) normalized.add(norm);
                        }
                        return normalized;
                    } else {
                        Row meta = new Row(key);
                        meta.put("url", url);
                        meta.put("responseCode", Integer.toString(gCode));
                        if (gType != null) meta.put("contentType", gType);
                        kvs.putRow("pt-crawl", meta);
                    }
                } catch (Exception e) {
                    try {
                        Row meta = new Row(Hasher.hash(url));
                        meta.put("url", url);
                        meta.put("error", e.getClass().getSimpleName());
                        if (e.getMessage() != null) meta.put("message", e.getMessage());
                        new KVSClient("localhost:8000").putRow("pt-crawl", meta);
                    } catch (Exception ignored) {}
                }
                finally {
                    if (head != null) try { head.disconnect();} catch (Exception e) {}
                    if (get != null) try { get.disconnect();} catch (Exception e) {}
                }
                return Collections.<String>emptyList();
            }).distinct();
            try{ Thread.sleep(50);} catch (Exception e) {}
        }

        ctx.output("Crawler completed\n");
    }

    private static Charset extractCharset(String contentType) {
        if (contentType == null) {
            return null;
        }
        String[] parts = contentType.split(";");
        for (String part : parts) {
            String trimmed = part.trim().toLowerCase();
            if (trimmed.startsWith("charset=")) {
                String value = part.substring(part.indexOf('=') + 1).trim();
                if (!value.isEmpty()) {
                    try {
                        return Charset.forName(value);
                    } catch (Exception ignore) {
                        return null;
                    }
                }
            }
        }
        return null;
    }
}