package cis5550.kvs;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class VersionedRow {
    private String key;
    private ConcurrentHashMap<String, TreeMap<Integer, byte[]>> columnVersions;
    private ConcurrentHashMap<String, Integer> currentVersions;
    
    public VersionedRow(String key) {
        this.key = key;
        this.columnVersions = new ConcurrentHashMap<>();
        this.currentVersions = new ConcurrentHashMap<>();
    }
    
    public String key() {
        return key;
    }
    
    public synchronized int put(String column, byte[] value) {
        columnVersions.computeIfAbsent(column, k -> new TreeMap<>());
        int nextVersion = currentVersions.getOrDefault(column, 0) + 1;
        columnVersions.get(column).put(nextVersion, value);
        currentVersions.put(column, nextVersion);
        return nextVersion;
    }
    
    public synchronized byte[] get(String column) {
        return get(column, -1);
    }
    
    public synchronized byte[] get(String column, int version) {
        TreeMap<Integer, byte[]> versions = columnVersions.get(column);
        if (versions == null) {
            return null;
        }
        
        if (version == -1) {
            Integer latestVersion = currentVersions.get(column);
            if (latestVersion == null) {
                return null;
            }
            return versions.get(latestVersion);
        } else {
            return versions.get(version);
        }
    }
    
    public synchronized int getCurrentVersion(String column) {
        return currentVersions.getOrDefault(column, 0);
    }
    
    public synchronized boolean hasColumn(String column) {
        return columnVersions.containsKey(column);
    }
    
    public synchronized Set<String> columns() {
        return new HashSet<>(columnVersions.keySet());
    }
}