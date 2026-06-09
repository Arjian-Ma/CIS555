package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.tools.Hasher;
import java.net.URL;

public class CrawlerTest {

    public static void run(FlameContext ctx, String[] args) throws Exception{
        ctx.output("TEST: Starting crawler with args: " + java.util.Arrays.toString(args) + "\n");
        
        if (args == null || args.length != 1 || args[0] == null || args[0].isEmpty()) {
            ctx.output("ERROR: expected exactly one argument: <seedURL>\n");
            return;
        }
        
        ctx.output("TEST: Raw seed URL: " + args[0] + "\n");
        
        String seedURL = Crawler.normalizeSeedURL(args[0]);
        ctx.output("TEST: Normalized seed URL: " + seedURL + "\n");
        
        if (seedURL == null){
            ctx.output("ERROR: seed URL is invalid or filtered\n"); 
            return;
        }
        
        String kvsMaster = ctx.getKVS().getCoordinator();
        ctx.output("TEST: KVS Master: " + kvsMaster + "\n");

        FlameRDD urlQueue = ctx.parallelize(java.util.List.of(seedURL));
        ctx.output("TEST: Initial queue count: " + urlQueue.count() + "\n");
        
        int iteration = 0;
        while (urlQueue.count() > 0){
            ctx.output("TEST: Iteration " + iteration + ", queue size: " + urlQueue.count() + "\n");
            urlQueue = urlQueue.flatMap((String url) -> {
                ctx.output("TEST: Processing URL: " + url + "\n");
                try {
                    // Check if already seen
                    String key = Hasher.hash(url);
                    KVSClient kvs = new KVSClient(kvsMaster);
                    boolean seen = (kvs.getRow("pt-crawl", key) != null);
                    ctx.output("TEST: Already seen? " + seen + "\n");
                    
                    if (seen) {
                        ctx.output("TEST: URL already crawled, skipping\n");
                        return java.util.Collections.<String>emptyList();
                    }
                    
                    // Check robots.txt
                    URL u = new URL(url);
                    String host = u.getHost();
                    ctx.output("TEST: Host: " + host + "\n");
                    
                    Crawler.ensureRobotsCached(kvs, u);
                    boolean allowed = Crawler.isAllowedByRobots(kvs, u, url);
                    ctx.output("TEST: Allowed by robots? " + allowed + "\n");
                    
                    if (!allowed) {
                        ctx.output("TEST: Blocked by robots.txt\n");
                        return java.util.Collections.<String>emptyList();
                    }
                    
                    ctx.output("TEST: Would attempt HTTP request here\n");
                    return java.util.Collections.<String>emptyList();
                    
                } catch (Exception e) {
                    ctx.output("TEST: Exception: " + e.getMessage() + "\n");
                    e.printStackTrace();
                    return java.util.Collections.<String>emptyList();
                }
            }).distinct();
            iteration++;
            if (iteration > 5) break; // Safety break
            try{ Thread.sleep(50);} catch (Exception e) {}
        }

        ctx.output("TEST: Crawler completed after " + iteration + " iterations\n");
    }
}