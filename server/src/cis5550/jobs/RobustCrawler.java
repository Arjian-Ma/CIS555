package cis5550.jobs;

import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.regex.Pattern;

import cis5550.flame.FlameContext;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;
import cis5550.tools.URLParser;

public class RobustCrawler {
    
    private static final int MAX_PAGES_PER_DOMAIN = 20000;
    private static final int MAX_DEPTH_PER_DOMAIN = 16;
    private static final int MAX_URL_LENGTH = 2048;
    private static final int MAX_CONTENT_SIZE = 10 * 1024 * 1024; // 10MB
    private static final Set<String> BLOCKED_EXTENSIONS = new HashSet<>(Arrays.asList(
        "jpg", "jpeg", "gif", "png", "bmp", "svg", "ico", "webp",
        "pdf", "doc", "docx", "xls", "xlsx", "ppt", "pptx",
        "zip", "rar", "tar", "gz", "7z",
        "mp3", "mp4", "avi", "mov", "wmv", "flv",
        "exe", "dmg", "pkg", "deb", "rpm"
    ));

    public static void run(FlameContext ctx, String[] args) throws Exception {
        if (args == null || args.length < 1 || args[0] == null || args[0].isEmpty()) {
            ctx.output("ERROR: expected at least one argument: <seedURL> [blacklistTable]\n");
            return;
        }
        
        String seedURL = normalizeSeedURL(args[0]);
        if (seedURL == null) {
            ctx.output("ERROR: seed URL is invalid or filtered\n");
            return;
        }
        
        String blacklistTable = (args.length > 1) ? args[1] : null;
        final String kvsMaster = ctx.getKVS().getCoordinator();

        FlameRDD urlQueue = ctx.parallelize(List.of(seedURL + "|0|" + extractDomain(seedURL)));

        FlameRDD.StringToIterable fetchOnce = (String urlWithMeta) -> {
            String[] parts = urlWithMeta.split("\\|", 3);
            if (parts.length != 3) return Collections.emptyList();
            
            String url = parts[0];
            int depth = Integer.parseInt(parts[1]);
            String domain = parts[2];
            
            HttpURLConnection head = null, get = null;
            try {
                String key = Hasher.hash(url);
                KVSClient kvs = new KVSClient(kvsMaster);

                // Check if already crawled
                if (kvs.getRow("pt-crawl", key) != null) {
                    return Collections.emptyList();
                }

                // Check blacklist
                if (blacklistTable != null && isBlacklisted(kvs, blacklistTable, url)) {
                    return Collections.emptyList();
                }

                // Domain limits
                if (depth > MAX_DEPTH_PER_DOMAIN || getDomainPageCount(kvs, domain) >= MAX_PAGES_PER_DOMAIN) {
                    return Collections.emptyList();
                }

                // URL validation
                if (url.length() > MAX_URL_LENGTH || !isValidURL(url)) {
                    return Collections.emptyList();
                }

                String host = new URL(url).getHost();
                
                // Robots.txt check
                try {
                    URL u = new URL(url);
                    ensureRobotsCached(kvs, u);
                    if (!isAllowedByRobots(kvs, u, url)) {
                        return Collections.emptyList();
                    }
                } catch (Exception e) {
                    logError("Robots check failed for " + url + ": " + e.getMessage());
                }

                // Rate limiting
                long delayMs = readCrawlDelayMsFromHostsOrDefault(kvs, host);
                long lastTs = readLastRequestTime(kvs, host);
                long nowTs = System.currentTimeMillis();
                long waitMs = delayMs - (nowTs - lastTs);
                if (waitMs > 0) {
                    try { Thread.sleep(waitMs); } catch (Exception e) {}
                }
                touchHostLast(kvs, host, nowTs);

                // HEAD request
                head = (HttpURLConnection) new URL(url).openConnection();
                head.setRequestMethod("HEAD");
                head.setInstanceFollowRedirects(false);
                head.setRequestProperty("User-Agent", "cis5550-crawler");
                head.setConnectTimeout(5000);
                head.setReadTimeout(5000);
                head.connect();
                
                int hCode = head.getResponseCode();
                
                // Handle redirects
                if (hCode >= 300 && hCode < 400) {
                    String location = head.getHeaderField("Location");
                    Row meta = new Row(key);
                    meta.put("url", url);
                    meta.put("responseCode", String.valueOf(hCode));
                    if (location != null) meta.put("location", location);
                    kvs.putRow("pt-crawl", meta);

                    if (location != null && !location.isEmpty()) {
                        String next = normalizeLink(url, location);
                        if (next != null && !next.equals(url)) {
                            String nextDomain = extractDomain(next);
                            return List.of(next + "|" + (depth + 1) + "|" + nextDomain);
                        }
                    }
                    return Collections.emptyList();
                }

                // Check content type and size
                String contentType = head.getContentType();
                boolean isHtml = contentType != null && contentType.toLowerCase().contains("text/html");
                String contentLengthStr = head.getHeaderField("Content-Length");
                
                if (!isHtml || hCode != 200) {
                    Row meta = new Row(key);
                    meta.put("url", url);
                    meta.put("responseCode", String.valueOf(hCode));
                    if (contentType != null) meta.put("contentType", contentType);
                    kvs.putRow("pt-crawl", meta);
                    return Collections.emptyList();
                }

                if (contentLengthStr != null) {
                    try {
                        long contentLength = Long.parseLong(contentLengthStr);
                        if (contentLength > MAX_CONTENT_SIZE) {
                            Row meta = new Row(key);
                            meta.put("url", url);
                            meta.put("responseCode", String.valueOf(hCode));
                            meta.put("error", "Content too large: " + contentLength);
                            kvs.putRow("pt-crawl", meta);
                            return Collections.emptyList();
                        }
                    } catch (NumberFormatException e) {}
                }

                // GET request
                get = (HttpURLConnection) new URL(url).openConnection();
                get.setRequestMethod("GET");
                get.setInstanceFollowRedirects(false);
                get.setRequestProperty("User-Agent", "cis5550-crawler");
                get.setConnectTimeout(5000);
                get.setReadTimeout(5000);
                get.connect();

                int gCode = get.getResponseCode();
                if (gCode == 200) {
                    byte[] bytes = get.getInputStream().readAllBytes();
                    if (bytes.length > MAX_CONTENT_SIZE) {
                        Row meta = new Row(key);
                        meta.put("url", url);
                        meta.put("responseCode", String.valueOf(gCode));
                        meta.put("error", "Content too large after download: " + bytes.length);
                        kvs.putRow("pt-crawl", meta);
                        return Collections.emptyList();
                    }

                    Charset charset = extractCharset(get.getContentType());
                    String body = new String(bytes, charset != null ? charset : StandardCharsets.UTF_8);

                    // Content deduplication
                    String contentHash = computeContentHash(body);
                    if (isDuplicateContent(kvs, contentHash, url)) {
                        return Collections.emptyList();
                    }

                    Row row = new Row(key);
                    row.put("url", url);
                    row.put("responseCode", String.valueOf(gCode));
                    row.put("contentType", get.getContentType());
                    row.put("length", String.valueOf(bytes.length));
                    row.put("page", body);
                    row.put("contentHash", contentHash);
                    
                    // Extract and store anchor text
                    Map<String, String> anchorTexts = extractAnchorTexts(body, url);
                    for (Map.Entry<String, String> entry : anchorTexts.entrySet()) {
                        row.put("anchor:" + Hasher.hash(entry.getKey()), entry.getValue());
                    }

                    kvs.putRow("pt-crawl", row);
                    incrementDomainPageCount(kvs, domain);

                    // Extract links
                    List<String> rawLinks = extractURLs(body);
                    List<String> normalizedLinks = new ArrayList<>();
                    
                    for (String href : rawLinks) {
                        String norm = normalizeLink(url, href);
                        if (norm != null && !norm.equals(url)) {
                            String linkDomain = extractDomain(norm);
                            normalizedLinks.add(norm + "|" + (depth + 1) + "|" + linkDomain);
                        }
                    }
                    
                    return normalizedLinks;
                } else {
                    Row meta = new Row(key);
                    meta.put("url", url);
                    meta.put("responseCode", String.valueOf(gCode));
                    kvs.putRow("pt-crawl", meta);
                }
            } catch (Exception e) {
                logError("Error processing URL " + url + ": " + e.getMessage());
                try {
                    Row meta = new Row(Hasher.hash(url));
                    meta.put("url", url);
                    meta.put("error", e.getClass().getSimpleName());
                    if (e.getMessage() != null) meta.put("message", e.getMessage());
                    new KVSClient(kvsMaster).putRow("pt-crawl", meta);
                } catch (Exception ignored) {}
            } finally {
                if (head != null) try { head.disconnect(); } catch (Exception e) {}
                if (get != null) try { get.disconnect(); } catch (Exception e) {}
            }
            return Collections.emptyList();
        };

        // Crawling loop with better frontier management
        int iteration = 0;
        while (urlQueue != null && urlQueue.count() > 0 && iteration < 1000) {
            ctx.output("Iteration " + iteration + ", URLs in queue: " + urlQueue.count() + "\n");
            
            // Process URLs and get new ones
            FlameRDD newUrls = urlQueue.flatMap(fetchOnce);
            if (newUrls == null) {
                ctx.output("FlatMap returned null, stopping crawler\n");
                break;
            }
            
            // Deduplicate and filter
            
            urlQueue = newUrls.distinct();
            /* 
            if (urlQueue != null && urlQueue.count() > 1000) {
                urlQueue = urlQueue.sample(0.8); // Sample to prevent explosion
            }
            */
            iteration++;
            try { Thread.sleep(100); } catch (Exception e) {}
        }

        ctx.output("Crawler completed after " + iteration + " iterations\n");
    }

    // Content deduplication using shingling
    private static String computeContentHash(String content) {
        try {
            // Simple content hash for exact duplicates
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(content.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (byte b : hash) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (Exception e) {
            return null;
        }
    }

    private static boolean isDuplicateContent(KVSClient kvs, String contentHash, String currentUrl) {
        if (contentHash == null) return false;
        try {
            Row existing = kvs.getRow("pt-content-hashes", contentHash);
            if (existing != null) {
                String canonicalUrl = existing.get("canonicalURL");
                if (canonicalUrl != null && !canonicalUrl.equals(currentUrl)) {
                    // Store as duplicate
                    Row duplicate = new Row(Hasher.hash(currentUrl));
                    duplicate.put("url", currentUrl);
                    duplicate.put("canonicalURL", canonicalUrl);
                    duplicate.put("responseCode", "200");
                    kvs.putRow("pt-crawl", duplicate);
                    return true;
                }
            } else {
                // First time seeing this content
                Row contentRow = new Row(contentHash);
                contentRow.put("canonicalURL", currentUrl);
                contentRow.put("firstSeen", String.valueOf(System.currentTimeMillis()));
                kvs.putRow("pt-content-hashes", contentRow);
            }
        } catch (Exception e) {
            logError("Content deduplication check failed: " + e.getMessage());
        }
        return false;
    }

    // Blacklist support with wildcards
    private static boolean isBlacklisted(KVSClient kvs, String blacklistTable, String url) {
        try {
            Iterator<Row> rows = kvs.scan(blacklistTable);
            while (rows.hasNext()) {
                Row row = rows.next();
                String pattern = row.get("pattern");
                String deleted = row.get("deleted");
                if (pattern != null && !"true".equals(deleted) && matchesWildcard(url, pattern)) {
                    return true;
                }
            }
        } catch (Exception e) {
            logError("Blacklist check failed: " + e.getMessage());
        }
        return false;
    }

    private static boolean matchesWildcard(String url, String pattern) {
        String regex = pattern.replace("*", ".*").replace("?", ".");
        return Pattern.matches(regex, url);
    }

    // Anchor text extraction
    private static Map<String, String> extractAnchorTexts(String html, String baseUrl) {
        Map<String, String> anchorTexts = new HashMap<>();
        if (html == null || html.isEmpty()) return anchorTexts;
        
        int i = 0;
        while (true) {
            int start = html.indexOf("<a", i);
            if (start < 0) break;
            
            int end = html.indexOf(">", start);
            if (end < 0) break;
            
            String tag = html.substring(start, end + 1);
            i = end + 1;
            
            // Extract href
            String href = extractAttribute(tag, "href");
            if (href == null || href.isEmpty()) continue;
            
            // Find closing tag
            int closeStart = html.indexOf("</a>", i);
            if (closeStart < 0) continue;
            
            String anchorText = html.substring(i, closeStart).trim();
            anchorText = cleanAnchorText(anchorText);
            
            if (!anchorText.isEmpty()) {
                String normalizedHref = normalizeLink(baseUrl, href);
                if (normalizedHref != null) {
                    String existing = anchorTexts.get(normalizedHref);
                    if (existing == null) {
                        anchorTexts.put(normalizedHref, anchorText);
                    } else {
                        anchorTexts.put(normalizedHref, existing + " " + anchorText);
                    }
                }
            }
            
            i = closeStart + 4;
        }
        
        return anchorTexts;
    }

    private static String extractAttribute(String tag, String attrName) {
        String pattern = attrName + "\\s*=\\s*[\"']([^\"']*)[\"']";
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(pattern, java.util.regex.Pattern.CASE_INSENSITIVE);
        java.util.regex.Matcher m = p.matcher(tag);
        return m.find() ? m.group(1) : null;
    }

    private static String cleanAnchorText(String text) {
        return text.replaceAll("<[^>]+>", "").replaceAll("\\s+", " ").trim();
    }

    // Domain management
    private static String extractDomain(String url) {
        try {
            return new URL(url).getHost();
        } catch (Exception e) {
            return "unknown";
        }
    }

    private static int getDomainPageCount(KVSClient kvs, String domain) {
        try {
            Row row = kvs.getRow("pt-domain-stats", domain);
            if (row != null && row.get("pageCount") != null) {
                return Integer.parseInt(row.get("pageCount"));
            }
        } catch (Exception e) {}
        return 0;
    }

    private static void incrementDomainPageCount(KVSClient kvs, String domain) {
        try {
            int current = getDomainPageCount(kvs, domain);
            Row row = new Row(domain);
            row.put("pageCount", String.valueOf(current + 1));
            row.put("lastUpdate", String.valueOf(System.currentTimeMillis()));
            kvs.putRow("pt-domain-stats", row);
        } catch (Exception e) {
            logError("Failed to update domain stats: " + e.getMessage());
        }
    }

    private static boolean isValidURL(String url) {
        try {
            URL u = new URL(url);
            String protocol = u.getProtocol();
            return "http".equals(protocol) || "https".equals(protocol);
        } catch (Exception e) {
            return false;
        }
    }

    private static void logError(String message) {
        System.err.println("[CRAWLER ERROR] " + message);
    }

    // Reuse existing methods from original crawler
    private static String normalizeSeedURL(String seedRaw) {
        return Crawler.normalizeSeedURL(seedRaw);
    }

    private static String normalizeLink(String baseUrl, String href) {
        return Crawler.normalizeLink(baseUrl, href);
    }

    private static List<String> extractURLs(String html) {
        return Crawler.extractURLs(html);
    }

    private static void ensureRobotsCached(KVSClient kvs, URL url) {
        Crawler.ensureRobotsCached(kvs, url);
    }

    private static boolean isAllowedByRobots(KVSClient kvs, URL url, String fullURL) {
        return Crawler.isAllowedByRobots(kvs, url, fullURL);
    }

    private static long readCrawlDelayMsFromHostsOrDefault(KVSClient kvs, String host) {
        return Crawler.readCrawlDelayMsFromHostsOrDefault(kvs, host);
    }

    private static long readLastRequestTime(KVSClient kvs, String host) {
        return Crawler.readLastRequestTime(kvs, host);
    }

    private static void touchHostLast(KVSClient kvs, String host, long ts) {
        Crawler.touchHostLast(kvs, host, ts);
    }

    private static Charset extractCharset(String contentType) {
        if (contentType == null) return null;
        String[] parts = contentType.split(";");
        for (String part : parts) {
            String trimmed = part.trim().toLowerCase(Locale.ROOT);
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