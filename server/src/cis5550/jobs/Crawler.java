package cis5550.jobs;

import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import cis5550.flame.FlameContext;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;
import cis5550.tools.URLParser;

public class Crawler {

    public static void run(FlameContext ctx, String[] args) throws Exception{
        if (args == null || args.length != 1 || args[0] == null || args[0].isEmpty()) {
            ctx.output("ERROR: expected exactly one argument: <seedURL>\n");
            return;
        }
        String seedURL = normalizeSeedURL(args[0]);
        if (seedURL == null){ctx.output("ERROR: seed URL is invalid or filtered\n"); return;}
        final String kvsMaster = ctx.getKVS().getCoordinator();

        FlameRDD urlQueue = ctx.parallelize(List.of(seedURL));

        FlameRDD.StringToIterable fetchOnce = (FlameRDD.StringToIterable) (String url) -> {
            HttpURLConnection head = null, get = null;
            try {
                String key = Hasher.hash(url);
                KVSClient kvs = new KVSClient(kvsMaster);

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
                    ensureRobotsCached(kvs, u);
                    if (!isAllowedByRobots(kvs, u, url)) {
                        return Collections.<String>emptyList();
                    }

                }catch (Exception e) {}

               long delayMs = readCrawlDelayMsFromHostsOrDefault(kvs, host);
               long lastTs = readLastRequestTime(kvs, host);
               long nowTs = System.currentTimeMillis();
               long waitMs = delayMs - (nowTs - lastTs);
               if (waitMs > 0) {
                try{ Thread.sleep(waitMs);} catch (Exception e) {}
               }
               touchHostLast(kvs, host, nowTs);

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
                            String norm = normalizeLink(url, next);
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
                        String norm = normalizeLink(url, href);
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
                log("Error processing URL " + url + ": " + e.getMessage());
                try {
                    Row meta = new Row(Hasher.hash(url));
                    meta.put("url", url);
                    meta.put("error", e.getClass().getSimpleName());
                    if (e.getMessage() != null) meta.put("message", e.getMessage());
                    new KVSClient(kvsMaster).putRow("pt-crawl", meta);
                } catch (Exception ignored) {}
            }
            finally {
                if (head != null) try { head.disconnect();} catch (Exception e) {}
                if (get != null) try { get.disconnect();} catch (Exception e) {}
            }
            return Collections.<String>emptyList();
        };
        
        while (urlQueue.count() > 0){
            urlQueue = urlQueue.flatMap(fetchOnce).distinct();
            try{ Thread.sleep(50);} catch (Exception e) {}
        }

        ctx.output("Crawler completed\n");

    }

    /* ---------------------------URL EXTRACTOR--------------------------------- */
    static List<String> extractURLs(String html){
        ArrayList<String> out = new ArrayList<>();
        if (html == null || html.isEmpty()) return out;
        int i = 0;
        while (true){
            int lt = html.indexOf('<', i);
            if (lt < 0) break;
            int gt = html.indexOf('>', lt+1);
            if (gt < 0) break;
            String tag = html.substring(lt+1, gt).trim();
            i = gt + 1;
            char first = tag.charAt(0);
            if (first =='/' || first == '!') continue;
            
            int p =0;
            while (p<tag.length() && !Character.isWhitespace(tag.charAt(p))) p++;
            String tagName = tag.substring(0, p).toLowerCase();
            if (!"a".equals(tagName)) continue;

            String rest = tag.substring(p);
            int hrefPos = indexOfIgnoreCase(rest, "href");
            if (hrefPos < 0) continue;

            int eq = rest.indexOf('=', hrefPos + 4);
            if (eq < 0) continue;

            int j = eq + 1;
            while (j < rest.length() && Character.isWhitespace(rest.charAt(j))) j++;
            if (j >= rest.length()) continue;
            
            String url = null;
            char q = rest.charAt(j);
            if (q == '"' || q =='\''){
                int end = rest.indexOf(q, j+1);
                if (end > j+1) url = rest.substring(j+1, end);
            }
            else {
                int end = j;
                while (end < rest.length() && !Character.isWhitespace(endChar(rest, end))) end++;
                url = rest.substring(j, end);
            }

            if (url != null) {
                url = url.trim();
                if (!url.isEmpty()) out.add(url);
            }
        }

        return out;
    }

    private static int indexOfIgnoreCase(String rest, String string) {
        String h = rest.toLowerCase();
        String n = string.toLowerCase();
        return h.indexOf(n);
    }

    private static char endChar(String s, int idx){
        char c = s.charAt(idx);
        return (c == '>') ? ' ' : c;
    }

    /* ---------------------------ROBOTS CACHING--------------------------------- */
    static final String USER_AGENT = "cis5550-crawler";

    static void ensureRobotsCached(KVSClient kvs, URL url){
        String hostKey = url.getHost();
        try {
            Row r = kvs.getRow("hosts", hostKey);
            if (r != null && r.get("robotsFetched") != null) return;

            Row marker =  new Row(hostKey);
            marker.put("robotsFetched", "in-progress");
            kvs.putRow("hosts", marker);

            String robotsUrl = new URL(url.getProtocol(), url.getHost(),url.getPort(), "/robots.txt").toString();

            HttpURLConnection connection = (HttpURLConnection) new URL(robotsUrl).openConnection();
            connection.setRequestMethod("GET");
            connection.setRequestProperty("User-Agent", USER_AGENT);
            connection.setConnectTimeout(8000);
            connection.setReadTimeout(8000);
            connection.connect();

            int responseCode = connection.getResponseCode();
            String body = null;
            try {
                if (responseCode == 200) {
                    byte[] bytes = connection.getInputStream().readAllBytes();
                    body = new String(bytes, StandardCharsets.UTF_8);
                }
            }catch (Exception e) {}

            long crawlDelayMs = 1000L;
            if (body != null && responseCode == 200) {
                List<RobotsRule> rules = parseRobots(body);
                Double delay = pickCrawlDelaySeconds(rules, USER_AGENT);
                if (delay == null) delay = pickCrawlDelaySeconds(rules, "*");
                if (delay != null && delay >0.0){
                    crawlDelayMs = (long)Math.max(0, Math.round(delay * 1000));
                }
            }

            Row out = new Row(hostKey);
            out.put("last", (r != null && r.get("last") != null) ? r.get("last") : Long.toString(System.currentTimeMillis()));
            out.put("robotsFetched", "yes");
            out.put("robotsStatus", Integer.toString(responseCode));
            if (body != null) out.put("robotsBody", body);
            kvs.putRow("hosts", out);

            connection.disconnect();
        } catch (Exception e) {
            try {
                Row out = new Row(url.getHost());
                out.put("robotsFetched", "yes");
                out.put("robotsStatus", "ERR");
                out.put("crewlDelayMs", "1000");
                kvs.putRow("hosts", out);
            } catch (Exception e2) {}
        }
    }
    
    static Double pickCrawlDelaySeconds(List<RobotsRule> rules, String agent){
        Double found = null;
        for (RobotsRule rule : rules){
            if ("crawl-delay".equals(rule.kind) && agent.equalsIgnoreCase(rule.agent) && rule.delaySec != null){
                found = rule.delaySec;
            }
        }
        return found;
    }

    static long readCrawlDelayMsFromHostsOrDefault(KVSClient kvs, String host){
        try {
            Row r = kvs.getRow("hosts", host);
            if (r != null && r.get("crawlDelayMs") != null) {
                return Long.parseLong(r.get("crawlDelayMs"));
            }
        } catch (Exception ignore) {}
        return 1000L;
    }
    
    static long readLastRequestTime(KVSClient kvs, String host){
        try {
            Row r = kvs.getRow("hosts", host);
            if (r != null && r.get("last") != null) {
                return Long.parseLong(r.get("last"));
            }
        } catch (Exception ignore) {}
        return 0L;
    }
    
    static void touchHostLast(KVSClient kvs, String host, long ts){
        try {
            Row r = kvs.getRow("hosts", host);
            Row out = new Row(host);
            if (r != null) {
                // preserve robots/cache fields we care about
                if (r.get("robotsFetched") != null) out.put("robotsFetched", r.get("robotsFetched"));
                if (r.get("robotsStatus") != null) out.put("robotsStatus", r.get("robotsStatus"));
                if (r.get("robotsBody") != null) out.put("robotsBody", r.get("robotsBody"));
                if (r.get("crawlDelayMs") != null) out.put("crawlDelayMs", r.get("crawlDelayMs"));
            }
            out.put("last", Long.toString(ts));
            kvs.putRow("hosts", out);
        } catch (Exception ignore) {}
    }

    static boolean isAllowedByRobots(KVSClient kvs, URL url, String fullURLForNormBase){
        try {
            Row r = kvs.getRow("hosts", url.getHost());
            if (r == null || r.get("robotsFetched") == null) return true;
            String body = r.get("robotsBody");
            String status = r.get("robotsStatus");
            if (status == null || !"200".equals(status)) return true;

            List<RobotsRule> rules = parseRobots(body);

            List<RobotsRule> specific = new ArrayList<>();
            List<RobotsRule> wildcard = new ArrayList<>();
            for (RobotsRule rule : rules){
                if (USER_AGENT.equalsIgnoreCase(rule.agent)) specific.add(rule);
                else if ("*".equals(rule.agent)) wildcard.add(rule);
            }
            List<RobotsRule> test = !specific.isEmpty() ? specific : wildcard;

            String path = url.getPath();
            if (path == null || path.isEmpty()) path = "/";

            for (RobotsRule rule : test){
                if (rule.path == null) continue;
                String rulePath = rule.path.startsWith("/") ? rule.path : "/" + rule.path;
                if (path.startsWith(rulePath)) {
                    if ("allow".equals(rule.kind)) return true;
                    if ("disallow".equals(rule.kind)){
                        if (rule.path.trim().isEmpty()) return true;
                        return false;
                    }
                }
            }
            return true;
        } catch (Exception e) {return true;}
    }

    static class RobotsRule {
        String agent;
        String kind;
        String path;
        Double delaySec;
        RobotsRule(String a, String k, String p, Double d) { agent = a; kind = k; path = p; delaySec = d; }
    }

    static List<RobotsRule>  parseRobots(String body){
        ArrayList<RobotsRule> out = new ArrayList<>();
        if (body == null) return out;

        String[] lines = body.split("\n");

        ArrayList<String> currentAgents = new ArrayList<>();
        for (String raw : lines){
            String line = raw.trim();
            int hash = line.indexOf('#');
            if (hash >= 0) line = line.substring(0, hash).trim();
            if (line.isEmpty()) {currentAgents.clear(); continue;}

            int colon = line.indexOf(':');
            if (colon <= 0) continue;
            String field = line.substring(0, colon).trim().toLowerCase();
            String value = line.substring(colon + 1).trim();

            switch (field){
                case "user-agent":
                    if (value.isEmpty()) break;
                    currentAgents.add(value.toLowerCase());
                    break;
                case "allow":
                case "disallow":
                    if (currentAgents.isEmpty()) currentAgents.add("*");
                    for (String agent : currentAgents){
                        out.add(new RobotsRule(agent, field, value, null));
                    }
                    break;

                case "crawl-delay":
                    if (currentAgents.isEmpty()) currentAgents.add("*");
                    Double d = null;
                    try { d = Double.parseDouble(value);} catch (Exception e) {}
                    if (d != null) {
                        for (String agent : currentAgents){
                            out.add(new RobotsRule(agent, field, null, d));
                        }
                    }
                default:
                    break;
            }
        }
        return out;
    }

    /* ---------------------------URL NORMALIZER--------------------------------- */
    private static final Set<String> BLOCKED_EXT = 
        new HashSet<>(Arrays.asList("jpg", "jpeg", "gif", "png", "txt"));

    public static String normalizeSeedURL(String seedRaw) {
        if (seedRaw == null || seedRaw.isEmpty()) return null;
        String s = stripFragment(seedRaw.trim());
        String[] p = URLParser.parseURL(s);
        if (p[0] == null || p[1] == null) return null;
        String proto = p[0].toLowerCase(Locale.ROOT);
        String host = p[1];
        String port = (p[2] != null) ? p[2] : defaultPort(proto);
        String path = (p[3] != null && !p[3].isEmpty()) ? p[3] : "/";
        path = ensureLeadingSlash(path);
        if (shouldFilter(proto, path)) return null;
        return build(proto, host, port, normalizePath(path));
    }

    public static String normalizeLink(String baseUrlNormalized, String hrefRaw){
        if (hrefRaw == null || hrefRaw.isEmpty()) return null;
        String href = hrefRaw.trim();
        if (href.isEmpty()) return null;
        if (href.startsWith("#")) return stripFragment(baseUrlNormalized);
        href = stripFragment(href);

        String[] base = URLParser.parseURL(baseUrlNormalized);
        if (base[0] == null || base[1] == null) return null;
        String baseProto = base[0].toLowerCase(Locale.ROOT);
        String baseHost = base[1];
        String basePort = (base[2] != null) ? base[2] : defaultPort(baseProto);
        String basePath = (base[3] != null && !base[3].isEmpty()) ? base[3] : "/";

        String[] abs = URLParser.parseURL(href);
        String outProto, outHost, outPort, outPath;
        
        if (abs[0] != null) {
            outProto = abs[0].toLowerCase(Locale.ROOT);
            if (!isHttpFamily(outProto)) return null;
            outHost = abs[1];
            if (outHost == null || outHost.isEmpty()) return null;
            outPort = (abs[2] != null) ? abs[2] : defaultPort(outProto);
            outPath = (abs[3] != null && !abs[3].isEmpty()) ? abs[3] : "/";
            outPath = ensureLeadingSlash(outPath);
            outPath = normalizePath(outPath);
        } else {
            if (href.startsWith("/")) {
                outProto = baseProto; outHost = baseHost; outPort = basePort; 
                outPath = normalizePath(ensureLeadingSlash(href));
            } else {
                String baseDir = basePath;
                if (!baseDir.endsWith("/")) {
                    int lastSlash = baseDir.lastIndexOf('/');
                    baseDir = (lastSlash >=0) ? baseDir.substring(0, lastSlash + 1) : "/";
                }
                outProto = baseProto; outHost = baseHost; outPort = basePort; 
                outPath = normalizePath(ensureLeadingSlash(baseDir + href));
            }
        }
        if (shouldFilter(outProto, outPath)) return null;
        return build(outProto, outHost, outPort, outPath);
    }

    private static String stripFragment(String url) {
        int i = url.indexOf('#');
        return (i >= 0) ? url.substring(0, i) : url;
    }

    private static boolean isHttpFamily(String proto) {
        return "http".equals(proto) || "https".equals(proto);
    }

    private static String defaultPort(String proto) {
        return "https".equals(proto) ? "443" : "80";
    }

    private static String ensureLeadingSlash(String path) {
        if (path == null || path.isEmpty()) return "/";
        return path.startsWith("/") ? path : "/" + path;
    }

    private static String normalizePath(String rawPath) {
        String path = rawPath, query = "";
        int q = rawPath.indexOf('?');
        if (q >= 0) {path = rawPath.substring(0, q); query = rawPath.substring(q);}
        
        Deque<String> stack = new ArrayDeque<>();
        for (String seg : path.split("/+")){
            if (seg.isEmpty() || seg.equals(".")) continue;
            if ("..".equals(seg)) {
                if (!stack.isEmpty()) stack.removeLast();
            }
            else stack.addLast(seg);
        }
        StringBuilder sb = new StringBuilder("/");
        Iterator<String> it = stack.iterator();
        while (it.hasNext()) {
            sb.append(it.next());
            if (it.hasNext()) sb.append('/');
        }
        if (!query.isEmpty()) sb.append(query);
        return sb.toString();
    }

    private static boolean shouldFilter(String proto, String pathLowerOrNull){
        if (!isHttpFamily(proto)) return true;
        if (pathLowerOrNull == null) return false;
        String path = pathLowerOrNull.toLowerCase(Locale.ROOT);
        String noQuery = path;
        int q = path.indexOf('?');
        if (q >= 0) noQuery = path.substring(0, q);
        int dot = noQuery.lastIndexOf('.');
        if (dot >= 0 && dot < noQuery.length() - 1) {
            String ext = noQuery.substring(dot + 1);
            if (BLOCKED_EXT.contains(ext)) return true;
        }
        return false;
    }

    private static String build(String proto, String host, String port, String path) {
        return proto + "://" + host + ":" + port + path;
    }

    private static Charset extractCharset(String contentType) {
        if (contentType == null) {
            return null;
        }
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

    private static void log(String message) {
    }

}
