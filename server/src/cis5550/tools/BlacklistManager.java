package cis5550.tools;

import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import java.util.*;

public class BlacklistManager {
    
    public static void createDefaultBlacklist(KVSClient kvs, String tableName) throws Exception {
        // Common problematic patterns
        String[] defaultPatterns = {
            // Dynamic content and session IDs
            "*sessionid=*",
            "*PHPSESSID=*", 
            "*jsessionid=*",
            "*sid=*",
            
            // Calendar and date-based traps
            "*/calendar/*",
            "*calendar.php*",
            "*date=*",
            "*year=*&month=*",
            
            // Search and filter pages
            "*search*",
            "*filter*",
            "*sort=*",
            "*page=*",
            "*offset=*",
            
            // Admin and private areas
            "*/admin/*",
            "*/wp-admin/*",
            "*/administrator/*",
            "*/private/*",
            "*/internal/*",
            
            // CGI and dynamic scripts
            "*/cgi-bin/*",
            "*.cgi*",
            "*.php?*=*&*=*", // Multiple parameters
            
            // File downloads
            "*.pdf",
            "*.doc",
            "*.docx", 
            "*.xls",
            "*.xlsx",
            "*.ppt",
            "*.pptx",
            "*.zip",
            "*.rar",
            "*.tar.gz",
            "*.exe",
            "*.dmg",
            
            // Media files
            "*.jpg",
            "*.jpeg", 
            "*.png",
            "*.gif",
            "*.bmp",
            "*.svg",
            "*.mp3",
            "*.mp4",
            "*.avi",
            "*.mov",
            
            // Known problematic sites
            "http*://*/wp-content/*",
            "http*://*/wp-includes/*",
            "http*://facebook.com/*",
            "http*://twitter.com/*",
            "http*://instagram.com/*",
            "http*://linkedin.com/*",
            
            // Infinite scroll and AJAX endpoints
            "*ajax*",
            "*api/*",
            "*/json/*",
            "*/xml/*",
            
            // Print and mobile versions
            "*print=*",
            "*mobile=*",
            "*/print/*",
            "*/mobile/*",
            
            // Dead/problematic domains from crawl errors
            "*vigna.dsi.unimi.it*",
            "*cis.poly.edu*",
            "*www.cindoc.csic.es*",
            "*webbrowsersintroduction.com*",
            "*oa.doria.fi*"
        };
        
        for (String pattern : defaultPatterns) {
            Row row = new Row(Hasher.hash(pattern));
            row.put("pattern", pattern);
            row.put("reason", "Default blacklist");
            row.put("created", String.valueOf(System.currentTimeMillis()));
            kvs.putRow(tableName, row);
        }
    }
    
    public static void addPattern(KVSClient kvs, String tableName, String pattern, String reason) throws Exception {
        Row row = new Row(Hasher.hash(pattern));
        row.put("pattern", pattern);
        row.put("reason", reason != null ? reason : "Manual addition");
        row.put("created", String.valueOf(System.currentTimeMillis()));
        kvs.putRow(tableName, row);
    }
    
    public static void removePattern(KVSClient kvs, String tableName, String pattern) throws Exception {
        // KVS doesn't have row-level delete, so we'll mark it as deleted
        Row row = new Row(Hasher.hash(pattern));
        row.put("pattern", pattern);
        row.put("deleted", "true");
        row.put("deletedAt", String.valueOf(System.currentTimeMillis()));
        kvs.putRow(tableName, row);
    }
    
    public static List<String> listPatterns(KVSClient kvs, String tableName) throws Exception {
        List<String> patterns = new ArrayList<>();
        Iterator<Row> rows = kvs.scan(tableName);
        while (rows.hasNext()) {
            Row row = rows.next();
            String pattern = row.get("pattern");
            String deleted = row.get("deleted");
            if (pattern != null && !"true".equals(deleted)) {
                patterns.add(pattern);
            }
        }
        return patterns;
    }
}