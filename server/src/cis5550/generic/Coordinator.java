package cis5550.generic;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import cis5550.webserver.*;

public class Coordinator {
    
    static class WorkerInfo {
        String id;
        String ip;
        int port;
        long lastPing;
        
        WorkerInfo(String id, String ip, int port) {
            this.id = id;
            this.ip = ip;
            this.port = port;
            this.lastPing = System.currentTimeMillis();
        }
        
        void updatePing() {
            this.lastPing = System.currentTimeMillis();
        }
    }
    
    private static ConcurrentHashMap<String, WorkerInfo> workers = new ConcurrentHashMap<>();
    
    public static String[] getWorkers() {
        long currentTime = System.currentTimeMillis();
        List<String> activeWorkers = new ArrayList<>();
        
        // Remove expired
        workers.entrySet().removeIf(entry -> {
            return (currentTime - entry.getValue().lastPing) > 15000;
        });
        
        for (WorkerInfo worker : workers.values()) {
            activeWorkers.add(worker.id + "," + worker.ip + ":" + worker.port);
        }
        
        Collections.sort(activeWorkers);
        return activeWorkers.toArray(new String[0]);
    }
    
    public static String workerTable() {
        String[] activeWorkers = getWorkers();
        StringBuilder table = new StringBuilder();
        table.append("<table border='1'>");
        table.append("<tr><th>ID</th><th>IP</th><th>Port</th></tr>");
        
        for (String workerStr : activeWorkers) {
            String[] parts = workerStr.split(",");
            String id = parts[0];
            String[] ipPort = parts[1].split(":");
            String ip = ipPort[0];
            String port = ipPort[1];
            
            table.append("<tr>");
            table.append("<td>").append(id).append("</td>");
            table.append("<td>").append(ip).append("</td>");
            table.append("<td><a href='http://").append(ip).append(":").append(port).append("/'>").append(port).append("</a></td>");
            table.append("</tr>");
        }
        
        table.append("</table>");
        return table.toString();
    }
    
    public static void registerRoutes() {
        Server.get("/ping", (req, res) -> {
            String id = req.queryParams("id");
            String portStr = req.queryParams("port");
            
            if (id == null || portStr == null) {
                res.status(400, "Bad Request");
                return "Bad Request";
            }
            
            try {
                int port = Integer.parseInt(portStr);
                String ip = req.ip();
                
                WorkerInfo worker = workers.get(id);
                if (worker != null) {
                    worker.ip = ip;
                    worker.port = port;
                    worker.updatePing();
                } else {
                    workers.put(id, new WorkerInfo(id, ip, port));
                }
                
                return "OK";
            } catch (NumberFormatException e) {
                res.status(400, "Bad Request");
                return "Bad Request";
            }
        });
        
        Server.get("/workers", (req, res) -> {
            String[] activeWorkers = getWorkers();
            StringBuilder response = new StringBuilder();
            response.append(activeWorkers.length).append("\n");
            
            for (String worker : activeWorkers) {
                response.append(worker).append("\n");
            }
            
            return response.toString();
        });
    }
}