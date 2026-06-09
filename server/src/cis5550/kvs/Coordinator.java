package cis5550.kvs;

import cis5550.generic.*;
import cis5550.webserver.*;

public class Coordinator extends cis5550.generic.Coordinator {
    
    public static void main(String[] args) {
        if (args.length != 1) {
            System.err.println("Usage: Coordinator <port>");
            System.exit(1);
        }
        
        try {
            int port = Integer.parseInt(args[0]);
            Server.port(port);
            
            // generic routes
            registerRoutes();
            
            // Register KVS-specific route
            Server.get("/", (req, res) -> {
                res.type("text/html");
                return "<html><head><title>KVS Coordinator</title></head><body>" +
                       "<h1>KVS Coordinator</h1>" +
                       workerTable() +
                       "</body></html>";
            });
            
        } catch (NumberFormatException e) {
            System.err.println("Invalid port number: " + args[0]);
            System.exit(1);
        }
    }
}