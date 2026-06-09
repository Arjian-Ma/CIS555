package cis5550.flame;

import cis5550.kvs.KVSClient;
import cis5550.tools.HTTP;
import cis5550.tools.Hasher;
import cis5550.tools.Partitioner;
import cis5550.tools.Partitioner.Partition;
import cis5550.tools.Serializer;
import java.io.*;
import java.util.*;

public class FlameContextImpl implements FlameContext {
    public String jarName;
    public String outString;
    public KVSClient kvs;
    public FlameContextImpl context;
    public Vector<String> flame_workers;

    public FlameContextImpl(String jarName, String coordString, Vector<String> flame_workers) {
        this.jarName = jarName;
        outString = "";
        kvs = new KVSClient(coordString);
        this.flame_workers = flame_workers;
        context = this;
    }

    public String invokeOperation(String opName, String in_table, byte[] lambda) throws IOException {
        return invokeOperation(opName, in_table, lambda, null);
    }

    public String invokeOperation(String opName, String in_table, byte[] lambda, HashMap<String, String> extras) throws IOException {
        String out_table = System.currentTimeMillis() + "-" + (int)(Math.random() * 100000);
        Partitioner p = new Partitioner();
        p.setKeyRangesPerWorker(10);
        int num_work = kvs.numWorkers();
        
        System.out.println("[DEBUG] KVS workers: " + num_work);
        if (num_work == 1) {
            p.addKVSWorker(kvs.getWorkerAddress(0), null, null);
            System.out.println("[DEBUG] Added KVS worker: " + kvs.getWorkerAddress(0) + " [null, null]");
        } else {
            p.addKVSWorker(kvs.getWorkerAddress(0), null, kvs.getWorkerID(1));
            System.out.println("[DEBUG] Added KVS worker: " + kvs.getWorkerAddress(0) + " [null, " + kvs.getWorkerID(1) + "]");
            for (int i = 1; i < num_work - 1; i++) {
                p.addKVSWorker(kvs.getWorkerAddress(i), kvs.getWorkerID(i), kvs.getWorkerID(i + 1));
                System.out.println("[DEBUG] Added KVS worker: " + kvs.getWorkerAddress(i) + " [" + kvs.getWorkerID(i) + ", " + kvs.getWorkerID(i+1) + "]");
            }
            p.addKVSWorker(kvs.getWorkerAddress(num_work - 1), kvs.getWorkerID(num_work - 1), null);
            System.out.println("[DEBUG] Added KVS worker: " + kvs.getWorkerAddress(num_work - 1) + " [" + kvs.getWorkerID(num_work-1) + ", null]");
        }

        System.out.println("[DEBUG] Flame workers: " + flame_workers.size());
        for (String flame_worker : flame_workers) {
            // flame_worker is in format "id,ip:port", we need just "ip:port"
            String workerAddress = flame_worker.split(",")[1];
            p.addFlameWorker(workerAddress);
            System.out.println("[DEBUG] Added Flame worker: " + workerAddress);
        }

        String extraParams = "";
        if (extras != null) {
            for (String key : extras.keySet()) {
            extraParams += "&"+key+"="+extras.get(key);
            }
        }

        Vector<Partition> partitions = p.assignPartitions();
        
        System.out.println("[DEBUG] Assigned " + partitions.size() + " partitions");

        Thread threads[] = new Thread[partitions.size()];
        String results[] = new String[partitions.size()];
        for (int i = 0; i < partitions.size(); i++) {
            Partition partition = partitions.elementAt(i);
            String kvsWorker = partition.kvsWorker;
            String fromKey = partition.fromKey;
            String toKeyExclusive = partition.toKeyExclusive;
            String assignedFlameWorker = partition.assignedFlameWorker;
            final String url = "http://"+assignedFlameWorker+"/"+opName+"?"+
                "in_table="+in_table+"&"+
                "out_table="+out_table+"&"+
                "coordinator="+kvs.getCoordinator()+
                (fromKey != null ? "&fromKey="+fromKey : "")+
                (toKeyExclusive != null ? "&toKeyExclusive="+toKeyExclusive : "")+
                extraParams;
            int j = i;
            threads[i] = new Thread(opName+" #"+i) {
                public void run() {
                    try {
                        results[j] = new String(HTTP.doRequest("POST", url, lambda).body());
                    } catch (Exception e) {
                        results[j] = "Exception: "+e;
                        e.printStackTrace();
                    }
                }
            };
            threads[i].start();
        }

        for (int i=0; i<threads.length; i++) {
            try {
                threads[i].join();
            } catch (InterruptedException ie) {
            }
        }

        if (results[0].contains("foldres:")) {
            System.out.println("accumulating");
            System.out.println(Arrays.toString(results));
            return foldAccumulate(results);
        }

        for (String res : results) {
        }

        return out_table;
    }

    public String foldAccumulate(String[] results) {
        double acc = 0;
        for (String res : results) {
            if (res == null) continue;
            int idx = res.indexOf("foldres:");
            if (idx < 0) continue;
            String resAcc = res.substring(idx + "foldres:".length());
            try {
                double v = Double.parseDouble(resAcc);
                acc += v;
            }catch (NumberFormatException e) {}
        }
        return Double.toString(acc);
    }

    public KVSClient getKVS() {
        return kvs;
    }

    public void output(String s) {
        outString += s;
    }

    public String getOutput() {
        if (outString.length() == 0) {
            return "output never called";
        }
        return outString;
    }

    public FlameRDD parallelize(List<String> list) throws Exception {
        String jobId = System.currentTimeMillis() + "-" + (int)(Math.random() * 100000);
        int counter = 0;
        for (String item : list) {
            counter++;
            kvs.put(jobId, Hasher.hash(""+counter), "value", item);
        }
        return new FlameRDDImpl(jobId, context);
    }

    public FlameRDD fromTable(String tableName, RowToString lambda) throws Exception {
        String out_table = invokeOperation("context/fromTable", tableName, Serializer.objectToByteArray(lambda));
        return new FlameRDDImpl(out_table, context);
    }
}