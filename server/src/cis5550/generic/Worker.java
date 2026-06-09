package cis5550.generic;

import java.net.URI;
import java.net.HttpURLConnection;

public class Worker {
    
    public static void startPingThread(String coordinatorAddress, String workerId, int workerPort) {
        Thread pingThread = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(5000); // 5s
                    
                    String pingUrl = "http://" + coordinatorAddress + "/ping?id=" + workerId + "&port=" + workerPort;
                    URI uri = URI.create(pingUrl);
                    HttpURLConnection conn = (HttpURLConnection) uri.toURL().openConnection();
                    conn.getResponseCode();
                    conn.disconnect();
                    
                } catch (Exception e) {
                }
            }
        });
        
        pingThread.setDaemon(true);
        pingThread.start();
    }
}