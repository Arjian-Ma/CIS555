package cis5550.tools;

import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import java.util.*;

public class CrawlerMonitor {
    
    public static class CrawlStats {
        public int totalPages = 0;
        public int successfulPages = 0;
        public int errorPages = 0;
        public int redirectPages = 0;
        public int duplicatePages = 0;
        public Map<String, Integer> domainCounts = new HashMap<>();
        public Map<String, Integer> errorTypes = new HashMap<>();
        public Map<Integer, Integer> responseCodes = new HashMap<>();
        public long totalBytes = 0;
        public long avgPageSize = 0;
    }
    
    public static CrawlStats generateStats(KVSClient kvs) throws Exception {
        CrawlStats stats = new CrawlStats();
        
        Iterator<Row> rows = kvs.scan("pt-crawl");
        while (rows.hasNext()) {
            Row row = rows.next();
            stats.totalPages++;
            
            String responseCode = row.get("responseCode");
            String error = row.get("error");
            String canonicalURL = row.get("canonicalURL");
            String length = row.get("length");
            String url = row.get("url");
            
            // Count by response code
            if (responseCode != null) {
                try {
                    int code = Integer.parseInt(responseCode);
                    stats.responseCodes.put(code, stats.responseCodes.getOrDefault(code, 0) + 1);
                    
                    if (code == 200) {
                        stats.successfulPages++;
                    } else if (code >= 300 && code < 400) {
                        stats.redirectPages++;
                    } else {
                        stats.errorPages++;
                    }
                } catch (NumberFormatException e) {}
            }
            
            // Count errors
            if (error != null) {
                stats.errorTypes.put(error, stats.errorTypes.getOrDefault(error, 0) + 1);
                stats.errorPages++;
            }
            
            // Count duplicates
            if (canonicalURL != null) {
                stats.duplicatePages++;
            }
            
            // Count by domain
            if (url != null) {
                try {
                    String domain = new java.net.URL(url).getHost();
                    stats.domainCounts.put(domain, stats.domainCounts.getOrDefault(domain, 0) + 1);
                } catch (Exception e) {}
            }
            
            // Sum bytes
            if (length != null) {
                try {
                    stats.totalBytes += Long.parseLong(length);
                } catch (NumberFormatException e) {}
            }
        }
        
        if (stats.successfulPages > 0) {
            stats.avgPageSize = stats.totalBytes / stats.successfulPages;
        }
        
        return stats;
    }
    
    public static void printStats(CrawlStats stats) {
        System.out.println("=== CRAWLER STATISTICS ===");
        System.out.println("Total pages processed: " + stats.totalPages);
        System.out.println("Successful pages (200): " + stats.successfulPages);
        System.out.println("Error pages: " + stats.errorPages);
        System.out.println("Redirect pages: " + stats.redirectPages);
        System.out.println("Duplicate pages: " + stats.duplicatePages);
        System.out.println("Total bytes downloaded: " + formatBytes(stats.totalBytes));
        System.out.println("Average page size: " + formatBytes(stats.avgPageSize));
        
        System.out.println("\n=== TOP DOMAINS ===");
        stats.domainCounts.entrySet().stream()
            .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
            .limit(10)
            .forEach(entry -> System.out.println(entry.getKey() + ": " + entry.getValue() + " pages"));
        
        System.out.println("\n=== RESPONSE CODES ===");
        stats.responseCodes.entrySet().stream()
            .sorted(Map.Entry.<Integer, Integer>comparingByValue().reversed())
            .forEach(entry -> System.out.println("HTTP " + entry.getKey() + ": " + entry.getValue()));
        
        if (!stats.errorTypes.isEmpty()) {
            System.out.println("\n=== ERROR TYPES ===");
            stats.errorTypes.entrySet().stream()
                .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                .forEach(entry -> System.out.println(entry.getKey() + ": " + entry.getValue()));
        }
    }
    
    public static void printDomainStats(KVSClient kvs) throws Exception {
        System.out.println("\n=== DOMAIN STATISTICS ===");
        Iterator<Row> rows = kvs.scan("pt-domain-stats");
        List<Map.Entry<String, Integer>> domainStats = new ArrayList<>();
        
        while (rows.hasNext()) {
            Row row = rows.next();
            String domain = row.key();
            String pageCount = row.get("pageCount");
            if (pageCount != null) {
                try {
                    domainStats.add(new AbstractMap.SimpleEntry<>(domain, Integer.parseInt(pageCount)));
                } catch (NumberFormatException e) {}
            }
        }
        
        domainStats.sort(Map.Entry.<String, Integer>comparingByValue().reversed());
        domainStats.stream().limit(20).forEach(entry -> 
            System.out.println(entry.getKey() + ": " + entry.getValue() + " pages"));
    }
    
    public static void printRecentErrors(KVSClient kvs, int limit) throws Exception {
        System.out.println("\n=== RECENT ERRORS (Last " + limit + ") ===");
        Iterator<Row> rows = kvs.scan("pt-crawl");
        List<String> errors = new ArrayList<>();
        
        while (rows.hasNext() && errors.size() < limit) {
            Row row = rows.next();
            String error = row.get("error");
            String message = row.get("message");
            String url = row.get("url");
            
            if (error != null) {
                String errorMsg = url + " -> " + error;
                if (message != null) {
                    errorMsg += ": " + message;
                }
                errors.add(errorMsg);
            }
        }
        
        errors.forEach(System.out::println);
    }
    
    private static String formatBytes(long bytes) {
        if (bytes < 1024) return bytes + " B";
        if (bytes < 1024 * 1024) return String.format("%.1f KB", bytes / 1024.0);
        if (bytes < 1024 * 1024 * 1024) return String.format("%.1f MB", bytes / (1024.0 * 1024));
        return String.format("%.1f GB", bytes / (1024.0 * 1024 * 1024));
    }
    
    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: java CrawlerMonitor <kvs-coordinator>");
            return;
        }
        
        KVSClient kvs = new KVSClient(args[0]);
        CrawlStats stats = generateStats(kvs);
        printStats(stats);
        printDomainStats(kvs);
        printRecentErrors(kvs, 10);
    }
}