package cis5550.tools;

import cis5550.kvs.KVSClient;

public class SetupBlacklist {
    
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Usage: java SetupBlacklist <kvs-coordinator> <blacklist-table-name>");
            System.out.println("Example: java SetupBlacklist localhost:8000 pt-blacklist");
            return;
        }
        
        String kvsCoordinator = args[0];
        String tableName = args[1];
        
        KVSClient kvs = new KVSClient(kvsCoordinator);
        
        System.out.println("Creating default blacklist in table: " + tableName);
        BlacklistManager.createDefaultBlacklist(kvs, tableName);
        
        System.out.println("Blacklist created successfully!");
        System.out.println("Patterns added:");
        
        for (String pattern : BlacklistManager.listPatterns(kvs, tableName)) {
            System.out.println("  " + pattern);
        }
        
        System.out.println("\nTo use this blacklist with the crawler:");
        System.out.println("java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 crawler.jar cis5550.jobs.RobustCrawler <seed-url> " + tableName);
    }
}