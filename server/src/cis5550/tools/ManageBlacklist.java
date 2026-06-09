package cis5550.tools;

import cis5550.kvs.KVSClient;

public class ManageBlacklist {
    
    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.out.println("Usage:");
            System.out.println("  Add pattern:    java ManageBlacklist <kvs-coordinator> <table> add <pattern> [reason]");
            System.out.println("  Remove pattern: java ManageBlacklist <kvs-coordinator> <table> remove <pattern>");
            System.out.println("  List patterns:  java ManageBlacklist <kvs-coordinator> <table> list");
            System.out.println();
            System.out.println("Examples:");
            System.out.println("  java ManageBlacklist localhost:8000 pt-blacklist add '*.facebook.com/*' 'Social media'");
            System.out.println("  java ManageBlacklist localhost:8000 pt-blacklist remove '*.pdf'");
            System.out.println("  java ManageBlacklist localhost:8000 pt-blacklist list");
            return;
        }
        
        String kvsCoordinator = args[0];
        String tableName = args[1];
        String action = args[2];
        
        KVSClient kvs = new KVSClient(kvsCoordinator);
        
        switch (action.toLowerCase()) {
            case "add":
                if (args.length < 4) {
                    System.out.println("Error: Pattern required for add action");
                    return;
                }
                String pattern = args[3];
                String reason = args.length > 4 ? args[4] : "Manual addition";
                BlacklistManager.addPattern(kvs, tableName, pattern, reason);
                System.out.println("Added pattern: " + pattern);
                break;
                
            case "remove":
                if (args.length < 4) {
                    System.out.println("Error: Pattern required for remove action");
                    return;
                }
                String removePattern = args[3];
                BlacklistManager.removePattern(kvs, tableName, removePattern);
                System.out.println("Removed pattern: " + removePattern);
                break;
                
            case "list":
                System.out.println("Blacklist patterns in " + tableName + ":");
                for (String p : BlacklistManager.listPatterns(kvs, tableName)) {
                    System.out.println("  " + p);
                }
                break;
                
            default:
                System.out.println("Unknown action: " + action);
                System.out.println("Valid actions: add, remove, list");
        }
    }
}