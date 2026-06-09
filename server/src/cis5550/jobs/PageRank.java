package cis5550.jobs;

import java.nio.charset.Charset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import cis5550.flame.FlameContext;
import cis5550.flame.FlamePair;
import cis5550.flame.FlamePairRDD;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;
import cis5550.tools.URLParser;

public class PageRank {

    private static final String SEP = "\u0001";
    final static double DAMPING = 0.85;
    final static double RANK_SOURCE = 1.0 - DAMPING;
    final static double THRESHOLD = 1e-7;
    final static int MAX_ITER = 2;
    final static int MAX_LINKS_PER_PAGE = 100; // Limit links per page to reduce rows

    public static void run(FlameContext ctx, String[] args) throws Exception{
        
        FlameRDD urlPageStrings = ctx.fromTable("pt-crawl", (Row row) -> {
            String url = row.get("url");
            String page = row.get("page");
            if (url == null || page == null) {
                return null;
            }
            return url + SEP + page;
        });

        FlamePairRDD state = urlPageStrings.mapToPair((String s) -> {
            int sep = s.indexOf(SEP);
            if (sep < 0) return null;

            String url = s.substring(0, sep);
            String page = s.substring(sep + 1);

            String u = Hasher.hash(url);

            List<String> rawLinks = extractURLs(page);
            Set<String> uniqueLinkHashes = new HashSet<>(); // Use Set to deduplicate
            
            // Remove self-loops
            String urlHash = u;

            for (String href : rawLinks){
                String normLink = normalizeLink(url, href);
                if (normLink == null) continue;
                String linkHash = Hasher.hash(normLink);
                
                // Skip self-loops
                if (linkHash.equals(urlHash)) continue;
                
                uniqueLinkHashes.add(linkHash);
                
                // Limit max links per page
                if (uniqueLinkHashes.size() >= MAX_LINKS_PER_PAGE) break;
            }

            String L = String.join(",", uniqueLinkHashes);
            String value = "1.0,1.0," + L;
            return new FlamePair(u, value);
        });

        ctx.output("Built state table\n");

        int iter = 0;
        while (true) {
            iter++;
            ctx.output("PageRank iteration " + iter + " started\n");

            FlamePairRDD transfer = state.flatMapToPair((FlamePair pair) -> {
                String uHash = pair._1();
                String value = pair._2();
                List<FlamePair> out = new ArrayList<>();
    
                if (uHash == null || value == null) return out;
    
                String[] parts = value.split(",", 3);
                if (parts.length < 2){
                    out.add(new FlamePair(uHash, "0.0"));
                    return out;
                }
    
                double rc;
                try { rc = Double.parseDouble(parts[0]); } catch (Exception e) { rc = 1.0; }
    
                String linkStr = (parts.length == 3 ? parts[2] : "");
                if (!linkStr.isEmpty()) {
                    String [] links = linkStr.split(",");
                    int n = links.length;
    
                    if (n>0){
                        double share = DAMPING * rc /n;
                        String shareStr = Double.toString(share);
    
                        for (String link : links){
                            if (link.isEmpty()) continue;
                            out.add(new FlamePair(link, shareStr));
                        }
                    }
                }
                out.add(new FlamePair(uHash, "0.0"));
                return out;
            });
            
            ctx.output("Built transfer table\n");

            FlamePairRDD newRankSums = transfer.foldByKey(
                "0.0", 
                (String acc, String v) -> {
                    double a = 0.0, b = 0.0;
                    try { a = Double.parseDouble(acc); } catch (Exception e) {}
                    try { b = Double.parseDouble(v); } catch (Exception e) {}
                    return Double.toString(a + b);
                }
            );

            ctx.output("Aggregated new Ranks\n");
            
            FlamePairRDD joined = state.join(newRankSums);
            
            FlamePairRDD updatedState = joined.flatMapToPair((FlamePair pair) -> {
                String uHash = pair._1();
                String joinedVal = pair._2();
                
                if (uHash == null || joinedVal == null) return List.of(new FlamePair(uHash, "1.0,1.0,"));
                int lastComma = joinedVal.lastIndexOf(',');
                if (lastComma < 0) return List.of(new FlamePair(uHash, joinedVal));
                
                String stateStr = joinedVal.substring(0, lastComma);
                String sumStr = joinedVal.substring(lastComma + 1);
                
                int c1 = stateStr.indexOf(',');
                int c2 = stateStr.indexOf(',', c1 + 1);
                
                if (c1 < 0 || c2 < 0) return List.of(new FlamePair(uHash, stateStr));
                
                String rcOldStr = stateStr.substring(0, c1);
                String rpOldStr = stateStr.substring(c1 + 1, c2);
                String L = (c2 + 1 < stateStr.length() ? stateStr.substring(c2 + 1) : "");
                
                double rcOld = 1.0;
                double sumTransfers = 0.0;
                try { rcOld = Double.parseDouble(rcOldStr); } catch (Exception e) {}
                try { sumTransfers = Double.parseDouble(sumStr); } catch (Exception e) {}
                
                double rcNew = RANK_SOURCE + sumTransfers;
                double rpNew = rcOld;
                String newVal = rcNew + "," + rpNew + "," + L;
                return List.of(new FlamePair(uHash, newVal));
            });
            
            ctx.output("One PageRank iteration done\n");

            FlamePairRDD diffPairs = updatedState.flatMapToPair((FlamePair pair) -> {
                String val = pair._2();
                double diff = 0.0;

                if (val != null) {
                    String [] p = val.split(",", 3);
                    if (p.length >=2){
                        double rc = 0.0, rp = 0.0;
                        try { rc = Double.parseDouble(p[0]); } catch (Exception e) {}
                        try { rp = Double.parseDouble(p[1]); } catch (Exception e) {}
                        diff = Math.abs(rc - rp);
                    }
                }
                return List.of(new FlamePair("max", Double.toString(diff)));
            });

            FlamePairRDD maxPair = diffPairs.foldByKey(
                "0.0",
                (String acc, String v) -> {
                    double a = 0.0, b = 0.0;
                    try { a = Double.parseDouble(acc); } catch (Exception e) {}
                    try { b = Double.parseDouble(v); } catch (Exception e) {}
                    return Double.toString(Math.max(a, b));
                }
            );

            FlameRDD maxRDD = maxPair.flatMap((FlamePair p) -> {
                return List.of(p._2());  
            });

            String maxStr = maxRDD.fold("0.0", (String a, String b)->{
                double x = 0.0, y = 0.0;
                try { x = Double.parseDouble(a); } catch (Exception e) {}
                try { y = Double.parseDouble(b); } catch (Exception e) {}
                return Double.toString(Math.max(x, y));
            });

            double maxDiff = 0.0;
            try { maxDiff = Double.parseDouble(maxStr); } catch (Exception e) {}
            state = updatedState;
            if (maxDiff < THRESHOLD || iter >= MAX_ITER) break;
        }
        String kvsMaster = ctx.getKVS().getCoordinator();
        final String finalKvsMaster = kvsMaster;

        state.flatMapToPair((FlamePair pair) -> {
            List<FlamePair> empty = new ArrayList<>();
            String uHash = pair._1();
            String value = pair._2();
            if (uHash == null || value == null) return empty;

            String[] parts = value.split(",", 3);
            if (parts.length < 1) return empty;
            String rcStr = parts[0];
            try {
                KVSClient kvs = new KVSClient(finalKvsMaster);
                Row out = new Row(uHash);
                out.put("rank", rcStr);
                kvs.putRow("pt-pageranks", out);
            } catch (Exception e) {}
            return empty;
        }).flatMap((FlamePair p) -> List.of("")).fold("", (String a, String b) -> "");

        ctx.output("PageRank completed\n");


       
    }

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

    

}
