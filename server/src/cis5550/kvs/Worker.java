package cis5550.kvs;

import java.io.*;
import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import cis5550.webserver.*;
import cis5550.tools.HTTP;

public class Worker extends cis5550.generic.Worker {

    private static ConcurrentHashMap<String, ConcurrentHashMap<String, VersionedRow>> tables = new ConcurrentHashMap<>();
    private static String storageDirectory;
    private static String coordinatorAddress;
    private static String workerId;
    private static List<String> workerList = new ArrayList<>();

    public static void main(String[] args) {
        if (args.length != 3) {
            System.err.println("Usage: Worker <port> <storageDirectory> <coordinatorAddress>");
            System.exit(1);
        }

        try {
            int port = Integer.parseInt(args[0]);
            String storageDir = args[1];
            storageDirectory = storageDir;
            coordinatorAddress = args[2];
            workerId = getOrCreateWorkerId(storageDir);
            Server.port(port);

            startPingThread(coordinatorAddress, workerId, port);
            startWorkerListUpdateThread();
            registerRoutes();

        } catch (NumberFormatException e) {
            System.err.println("Invalid port number: " + args[0]);
            System.exit(1);
        } catch (Exception e) {
            System.err.println("Error starting worker: " + e.getMessage());
            System.exit(1);
        }
    }

    private static String getOrCreateWorkerId(String storageDir) throws IOException {
        File dir = new File(storageDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }

        File idFile = new File(dir, "id");

        if (idFile.exists()) {
            try (BufferedReader reader = new BufferedReader(new FileReader(idFile))) {
                return reader.readLine().trim();
            }
        } else {
            String id = generateRandomId();
            try (PrintWriter writer = new PrintWriter(new FileWriter(idFile))) {
                writer.print(id);
            }
            return id;
        }
    }

    private static String generateRandomId() {
        Random random = new Random();
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 5; i++) {
            char c = (char) ('a' + random.nextInt(26));
            sb.append(c);
        }
        return sb.toString();
    }

    private static void registerRoutes() {
        // Whole-row PUT
        Server.put("/data/:table", (req, res) -> {
            String tableName = req.params("table");
            byte[] body = req.bodyAsBytes();
            if (body == null || body.length == 0) {
                res.status(400, "Bad Request");
                return "Bad Request";
            }
            Row row;
            try {
                row = Row.readFrom(new java.io.ByteArrayInputStream(body));
            } catch (Exception e) {
                res.status(400, "Bad Request");
                return "Bad Request";
            }
            if (row == null || row.key() == null) {
                res.status(400, "Bad Request");
                return "Bad Request";
            }
            for (String column : row.columns()) {
                byte[] val = row.getBytes(column);
                if (val != null) {
                    putRow(tableName, row.key(), column, val);
                }
            }
            return "OK";
        });

        // Batched Whole-row PUT
        Server.put("/data/:table/batchPutRow", (req, res) -> {
            String tableName = req.params("table");

            byte[] body = req.bodyAsBytes();
            if (body == null || body.length == 0) {
                res.status(400, "Bad Request");
                return "Bad Request";
            }

            ByteArrayInputStream in = new ByteArrayInputStream(body);
            ArrayList<Row> rows = new ArrayList<>();
            while (true) {
                Row row = null;
                try {
                    row = Row.readFrom(in);
                } catch (Exception e) {
                    res.status(400, "Bad Request");
                    return "Bad Request";
                }

                if (row == null)
                    break; // EOF: no more rows

                if (row.key() == null) {
                    res.status(400, "Bad Request");
                    return "Bad Request";
                }
                rows.add(row);
            }
            // Write all rows
            for (Row row : rows){
                for (String col : row.columns()) {
                    byte[] v = row.getBytes(col);
                    if (v != null)
                        putRow(tableName, row.key(), col, v);
                }
            }
            return "OK";
        });


        class PutItem {
            String row, col;
            byte[] value;
            PutItem(String r, String c, byte[] v) { row=r; col=c; value=v; }
        }
        // Batch PUT
        Server.put("/data/:table/batchPut", (req, res) -> {
            String tableName = req.params("table");
            byte[] body = req.bodyAsBytes();
            if (body == null || body.length == 0) {
                res.status(400, "Bad Request");
                return "Bad Request";
            }
            ByteBuffer buf = ByteBuffer.wrap(body);
            ArrayList<PutItem> putRequests = new ArrayList<>();
            try {
                while (buf.remaining() > 0) {
                    if (buf.remaining() < 4) throw new Exception("Truncated length");
                    int rowLen = buf.getInt();
                    if (buf.remaining() < rowLen) throw new Exception("Row Truncated");
                    byte[] rowBytes = new byte[rowLen];
                    buf.get(rowBytes);
                    String row = new String(rowBytes, StandardCharsets.UTF_8);

                    if (buf.remaining() < 4) throw new Exception("Truncated length");
                    int colLen = buf.getInt();
                    if (buf.remaining() < colLen) throw new Exception("Column Truncated");
                    byte[] colBytes = new byte[colLen];
                    buf.get(colBytes);
                    String col = new String(colBytes, StandardCharsets.UTF_8);

                    if (buf.remaining() < 4) throw new Exception("Truncated length");
                    int valLen = buf.getInt();
                    if (buf.remaining() < valLen) throw new Exception("Value Truncated");
                    byte[] valBytes = new byte[valLen];
                    buf.get(valBytes);

                    putRequests.add(new PutItem(row, col, valBytes));
                }
            } catch (Exception e){
                res.status(400, "Bad Request");
                return "Bad Request";
            }
            for (PutItem put : putRequests){
                putRow(tableName, put.row, put.col, put.value);
            }

            return "OK";
        });


        // PUT/CPUT
        Server.put("/data/:table/:row/:column", (req, res) -> {
            String tableName = req.params("table");
            String rowKey = req.params("row");
            String columnName = req.params("column");
            byte[] data = req.bodyAsBytes();

            // CPUT
            String ifColumn = req.queryParams("ifcolumn");
            String equals = req.queryParams("equals");

            if (ifColumn != null && equals != null) {
                VersionedRow row = getVersionedRow(tableName, rowKey);
                if (row == null || !row.hasColumn(ifColumn)) {
                    return "FAIL";
                }

                byte[] currentValue = row.get(ifColumn);
                if (currentValue == null || !Arrays.equals(currentValue, equals.getBytes())) {
                    return "FAIL";
                }
            }

            int version = putRow(tableName, rowKey, columnName, data);

            // Replication: forward to next two workers
            if (isResponsibleForKey(rowKey)) {
                replicatePut(tableName, rowKey, columnName, data);
            }

            res.header("Version", String.valueOf(version));
            return "OK";
        });

        // List of tables
        Server.get("/tables", (req, res) -> {
            res.type("text/plain");
            StringBuilder response = new StringBuilder();
            Set<String> allTables = getAllTableNames();
            for (String tableName : allTables) {
                response.append(tableName).append("\n");
            }
            return response.toString();
        });

        // User interface - main page
        Server.get("/", (req, res) -> {
            res.type("text/html");
            StringBuilder html = new StringBuilder();
            html.append("<html><body><table border='1'>");
            html.append("<tr><th>Table</th><th>Number of keys</th></tr>");

            Set<String> allTables = getAllTableNames();
            for (String tableName : allTables) {
                int keyCount = getTableSize(tableName);
                html.append("<tr><td><a href='/view/").append(tableName).append("'>").append(tableName).append("</a></td>");
                html.append("<td>").append(keyCount).append("</td></tr>");
            }

            html.append("</table></body></html>");
            return html.toString();
        });

        // Table viewer with pagination
        Server.get("/view/:table", (req, res) -> {
            String tableName = req.params("table");
            String fromRow = req.queryParams("fromRow");

            if (!tableExists(tableName)) {
                res.status(404, "Not Found");
                return "Table not found";
            }

            res.type("text/html");
            StringBuilder html = new StringBuilder();
            html.append("<html><body><h1>Table: ").append(tableName).append("</h1>");

            List<String> sortedKeys = getTableKeys(tableName);
            Collections.sort(sortedKeys);

            // Filter keys based on fromRow parameter
            List<String> filteredKeys = new ArrayList<>();
            for (String key : sortedKeys) {
                if (fromRow == null || key.compareTo(fromRow) >= 0) {
                    filteredKeys.add(key);
                }
            }

            // Get columns from first 10 rows
            Set<String> allColumns = new TreeSet<>();
            int rowCount = 0;
            for (String key : filteredKeys) {
                if (rowCount >= 10) break;
                VersionedRow row = getVersionedRow(tableName, key);
                if (row != null) {
                    allColumns.addAll(row.columns());
                }
                rowCount++;
            }

            // Build HTML table
            html.append("<table border='1'><tr><th>Row Key</th>");
            for (String col : allColumns) {
                html.append("<th>").append(col).append("</th>");
            }
            html.append("</tr>");

            rowCount = 0;
            String nextKey = null;
            for (String key : filteredKeys) {
                if (rowCount >= 10) {
                    nextKey = key;
                    break;
                }
                VersionedRow row = getVersionedRow(tableName, key);
                if (row != null) {
                    html.append("<tr><td>").append(key).append("</td>");

                    for (String col : allColumns) {
                        html.append("<td>");
                        byte[] value = row.get(col);
                        if (value != null) {
                            html.append(new String(value));
                        }
                        html.append("</td>");
                    }
                    html.append("</tr>");
                }
                rowCount++;
            }

            html.append("</table>");

            // Add Next link if there are more rows
            if (nextKey != null) {
                html.append("<p><a href='/view/").append(tableName).append("?fromRow=").append(nextKey).append("'>Next</a></p>");
            }

            html.append("</body></html>");
            return html.toString();
        });

        // Whole-row read
        Server.get("/data/:table/:row", (req, res) -> {
            String tableName = req.params("table");
            String rowKey = req.params("row");

            Row row = getRow(tableName, rowKey);
            if (row == null) {
                res.status(404, "Not Found");
                return null;
            }

            res.bodyAsBytes(row.toByteArray());
            return null;
        });

        // Row count
        Server.get("/count/:table", (req, res) -> {
            String tableName = req.params("table");

            if (!tableExists(tableName)) {
                res.status(404, "Not Found");
                return null;
            }

            int count = getTableSize(tableName);
            return String.valueOf(count);
        });

        // Rename table
        Server.put("/rename/:table", (req, res) -> {
            String oldName = req.params("table");
            String newName = req.body();

            if (!tableExists(oldName)) {
                res.status(404, "Not Found");
                return "Not Found";
            }

            if (tableExists(newName)) {
                res.status(409, "Conflict");
                return "Conflict";
            }

            if (oldName.startsWith("pt-") && !newName.startsWith("pt-")) {
                res.status(400, "Bad Request");
                return "Bad Request";
            }

            if (oldName.startsWith("pt-")) {
                try {
                    File oldDir = new File(storageDirectory, oldName);
                    File newDir = new File(storageDirectory, newName);
                    java.nio.file.Files.move(oldDir.toPath(), newDir.toPath());
                } catch (Exception e) {
                    res.status(500, "Internal Server Error");
                    return "Error";
                }
            } else {
                ConcurrentHashMap<String, VersionedRow> table = tables.remove(oldName);
                if (table != null) {
                    if (newName.startsWith("pt-")){
                        File tableDir = new File(storageDirectory, newName);
                        if (!tableDir.exists()){
                            tableDir.mkdirs();
                        }
                        for (Map.Entry<String, VersionedRow> entry : table.entrySet()) {
                            String rowKey = entry.getKey();
                            VersionedRow vrow = entry.getValue();
                            writeToDisk(newName, rowKey, vrow);
                        }
                    }
                    tables.put(newName, table);
                }
            }

            return "OK";
        });

        // Delete table
        Server.put("/delete/:table", (req, res) -> {
            String tableName = req.params("table");

            if (!tableExists(tableName)) {
                res.status(404, "Not Found");
                return "Not Found";
            }

            if (tableName.startsWith("pt-")) {
                try {
                    File tableDir = new File(storageDirectory, tableName);
                    deleteDirectory(tableDir);
                } catch (Exception e) {
                    res.status(500, "Internal Server Error");
                    return "Error";
                }
            } else {
                tables.remove(tableName);
            }

            return "OK";
        });

        // Streaming read
        Server.get("/data/:table", (req, res) -> {
            String tableName = req.params("table");
            String startRow = req.queryParams("startRow");
            String endRowExclusive = req.queryParams("endRowExclusive");

            if (!tableExists(tableName)) {
                res.status(404, "Not Found");
                return null;
            }

            res.type("text/plain");

            if (tableName.startsWith("pt-")) {
                streamFromDisk(tableName, startRow, endRowExclusive, res);
            } else {
                streamFromMemory(tableName, startRow, endRowExclusive, res);
            }

            return null;
        });

        // GET
        Server.get("/data/:table/:row/:column", (req, res) -> {
            String tableName = req.params("table");
            String rowKey = req.params("row");
            String columnName = req.params("column");
            String versionParam = req.queryParams("version");

            VersionedRow row = getVersionedRow(tableName, rowKey);
            if (row == null) {
                res.status(404, "Not Found");
                return null;
            }

            byte[] data;
            int version;

            if (versionParam != null) {
                try {
                    int requestedVersion = Integer.parseInt(versionParam);
                    data = row.get(columnName, requestedVersion);
                    version = requestedVersion;
                } catch (NumberFormatException e) {
                    res.status(400, "Bad Request");
                    return "Invalid version number";
                }
            } else {
                data = row.get(columnName);
                version = row.getCurrentVersion(columnName);
            }

            if (data == null) {
                res.status(404, "Not Found");
                return null;
            }

            res.header("Version", String.valueOf(version));
            res.bodyAsBytes(data);
            return null;
        });
    }

    private static int putRow(String tableName, String rowKey, String columnName, byte[] data) {
        tables.computeIfAbsent(tableName, k -> new ConcurrentHashMap<>());
        ConcurrentHashMap<String, VersionedRow> table = tables.get(tableName);

        VersionedRow row = table.computeIfAbsent(rowKey, k -> new VersionedRow(rowKey));
        int version = row.put(columnName, data);

        // Write to disk if persistent table
        if (tableName.startsWith("pt-")) {
            writeToDisk(tableName, rowKey, row);
        }

        return version;
    }

    private static void writeToDisk(String tableName, String rowKey, VersionedRow row) {
        try {
            File tableDir = new File(storageDirectory, tableName);
            if (!tableDir.exists()) {
                tableDir.mkdirs();
            }

            String encodedKey = cis5550.tools.KeyEncoder.encode(rowKey);
            File rowFile;

            // Subdirectory support
            if (encodedKey.length() >= 6) {
                String subDirName = "__" + encodedKey.substring(0, 2);
                File subDir = new File(tableDir, subDirName);
                if (!subDir.exists()) {
                    subDir.mkdirs();
                }
                rowFile = new File(subDir, encodedKey);
            } else {
                rowFile = new File(tableDir, encodedKey);
            }

            // Convert VersionedRow to Row for serialization
            Row simpleRow = new Row(rowKey);
            for (String column : row.columns()) {
                byte[] value = row.get(column);
                if (value != null) {
                    simpleRow.put(column, value);
                }
            }

            try (FileOutputStream fos = new FileOutputStream(rowFile)) {
                fos.write(simpleRow.toByteArray());
            }
        } catch (Exception e) {
        }
    }

    private static VersionedRow getVersionedRow(String tableName, String rowKey) {
        if (tableName.startsWith("pt-")) {
            return readFromDisk(tableName, rowKey);
        }

        ConcurrentHashMap<String, VersionedRow> table = tables.get(tableName);
        if (table == null) {
            return null;
        }
        return table.get(rowKey);
    }

    private static Row getRow(String tableName, String rowKey) {
        if (tableName.startsWith("pt-")) {
            try {
                File tableDir = new File(storageDirectory, tableName);
                String encodedKey = cis5550.tools.KeyEncoder.encode(rowKey);
                File rowFile = getRowFile(tableDir, encodedKey);

                if (!rowFile.exists()) {
                    return null;
                }

                byte[] data = java.nio.file.Files.readAllBytes(rowFile.toPath());
                return Row.readFrom(new ByteArrayInputStream(data));
            } catch (Exception e) {
                return null;
            }
        }

        VersionedRow vrow = getVersionedRow(tableName, rowKey);
        if (vrow == null) {
            return null;
        }

        Row row = new Row(rowKey);
        for (String column : vrow.columns()) {
            byte[] value = vrow.get(column);
            if (value != null) {
                row.put(column, new String(value));
            }
        }
        return row;
    }

    private static VersionedRow readFromDisk(String tableName, String rowKey) {
        try {
            File tableDir = new File(storageDirectory, tableName);
            String encodedKey = cis5550.tools.KeyEncoder.encode(rowKey);
            File rowFile = getRowFile(tableDir, encodedKey);

            if (!rowFile.exists()) {
                return null;
            }

            byte[] data = java.nio.file.Files.readAllBytes(rowFile.toPath());
            Row row = Row.readFrom(new ByteArrayInputStream(data));

            VersionedRow vrow = new VersionedRow(rowKey);
            for (String column : row.columns()) {
                String value = row.get(column);
                if (value != null) {
                    vrow.put(column, value.getBytes());
                }
            }
            return vrow;
        } catch (Exception e) {
            return null;
        }
    }

    private static boolean tableExists(String tableName) {
        if (tableName.startsWith("pt-")) {
            File tableDir = new File(storageDirectory, tableName);
            return tableDir.exists() && tableDir.isDirectory();
        }
        return tables.containsKey(tableName);
    }

    private static void streamFromDisk(String tableName, String startRow, String endRowExclusive, Response res) {
        try {
            File tableDir = new File(storageDirectory, tableName);
            if (!tableDir.exists()) return;

            List<String> keys = getAllKeysFromDisk(tableDir);

            // Filter keys
            keys.removeIf(key ->
                    (startRow != null && key.compareTo(startRow) < 0) ||
                            (endRowExclusive != null && key.compareTo(endRowExclusive) >= 0)
            );

            Collections.sort(keys);

            for (String key : keys) {
                Row row = getRow(tableName, key);
                if (row != null) {
                    res.write(row.toByteArray());
                    res.write("\n".getBytes());
                }
            }
            res.write("\n".getBytes());
        } catch (Exception e) {
        }
    }

    private static void streamFromMemory(String tableName, String startRow, String endRowExclusive, Response res) {
        try {
            ConcurrentHashMap<String, VersionedRow> table = tables.get(tableName);
            if (table == null) return;

            List<String> keys = new ArrayList<>(table.keySet());
            Collections.sort(keys);

            for (String key : keys) {
                if ((startRow == null || key.compareTo(startRow) >= 0) &&
                        (endRowExclusive == null || key.compareTo(endRowExclusive) < 0)) {

                    VersionedRow vrow = table.get(key);
                    Row row = new Row(key);
                    for (String column : vrow.columns()) {
                        byte[] value = vrow.get(column);
                        if (value != null) {
                            row.put(column, new String(value));
                        }
                    }
                    res.write(row.toByteArray());
                    res.write("\n".getBytes());
                }
            }
            res.write("\n".getBytes());
        } catch (Exception e) {
        }
    }

    private static Set<String> getAllTableNames() {
        Set<String> allTables = new TreeSet<>(tables.keySet());

        // Add persistent tables from disk
        File storageDir = new File(storageDirectory);
        if (storageDir.exists()) {
            File[] dirs = storageDir.listFiles();
            if (dirs != null) {
                for (File dir : dirs) {
                    if (dir.isDirectory() && dir.getName().startsWith("pt-")) {
                        allTables.add(dir.getName());
                    }
                }
            }
        }

        return allTables;
    }

    private static int getTableSize(String tableName) {
        if (tableName.startsWith("pt-")) {
            File tableDir = new File(storageDirectory, tableName);
            if (!tableDir.exists()) return 0;
            return getAllKeysFromDisk(tableDir).size();
        }

        ConcurrentHashMap<String, VersionedRow> table = tables.get(tableName);
        return table != null ? table.size() : 0;
    }

    private static List<String> getTableKeys(String tableName) {
        List<String> keys = new ArrayList<>();

        if (tableName.startsWith("pt-")) {
            File tableDir = new File(storageDirectory, tableName);
            if (tableDir.exists()) {
                keys = getAllKeysFromDisk(tableDir);
            }
        } else {
            ConcurrentHashMap<String, VersionedRow> table = tables.get(tableName);
            if (table != null) {
                keys.addAll(table.keySet());
            }
        }

        return keys;
    }

    private static void deleteDirectory(File dir) throws Exception {
        if (dir.exists()) {
            File[] files = dir.listFiles();
            if (files != null) {
                for (File file : files) {
                    if (file.isDirectory()) {
                        deleteDirectory(file);
                    } else {
                        file.delete();
                    }
                }
            }
            dir.delete();
        }
    }

    // Helper method to get row file with subdirectory support
    private static File getRowFile(File tableDir, String encodedKey) {
        if (encodedKey.length() >= 6) {
            String subDirName = "__" + encodedKey.substring(0, 2);
            File subDir = new File(tableDir, subDirName);
            return new File(subDir, encodedKey);
        } else {
            return new File(tableDir, encodedKey);
        }
    }

    // Helper method to get all keys from disk with subdirectory support
    private static List<String> getAllKeysFromDisk(File tableDir) {
        List<String> keys = new ArrayList<>();

        File[] files = tableDir.listFiles();
        if (files != null) {
            for (File file : files) {
                // Skip hidden/system files like .DS_Store
                if (file.getName().startsWith(".")) {
                    continue;
                }
                if (file.isFile()) {
                    try {
                        keys.add(cis5550.tools.KeyEncoder.decode(file.getName()));
                    } catch (Exception e) {
                        // Skip files that can't be decoded (not valid keys)
                        continue;
                    }
                } else if (file.isDirectory() && file.getName().startsWith("__")) {
                    File[] subFiles = file.listFiles();
                    if (subFiles != null) {
                        for (File subFile : subFiles) {
                            // Skip hidden/system files
                            if (subFile.getName().startsWith(".")) {
                                continue;
                            }
                            if (subFile.isFile()) {
                                try {
                                    keys.add(cis5550.tools.KeyEncoder.decode(subFile.getName()));
                                } catch (Exception e) {
                                    // Skip files that can't be decoded (not valid keys)
                                    continue;
                                }
                            }
                        }
                    }
                }
            }
        }

        return keys;
    }

    // Worker list update thread
    private static void startWorkerListUpdateThread() {
        Thread updateThread = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(5000);
                    updateWorkerList();
                } catch (Exception e) {
                }
            }
        });
        updateThread.setDaemon(true);
        updateThread.start();
    }

    private static void updateWorkerList() {
        try {
            HTTP.Response response = HTTP.doRequest("GET", "http://" + coordinatorAddress + "/workers", null);
            if (response.statusCode() == 200) {
                String[] lines = new String(response.body()).split("\n");
                if (lines.length > 0) {
                    int count = Integer.parseInt(lines[0]);
                    List<String> newWorkerList = new ArrayList<>();
                    for (int i = 1; i <= count; i++) {
                        newWorkerList.add(lines[i]);
                    }
                    synchronized (workerList) {
                        workerList.clear();
                        workerList.addAll(newWorkerList);
                    }
                }
            }
        } catch (Exception e) {
        }
    }

    private static boolean isResponsibleForKey(String key) {
        synchronized (workerList) {
            if (workerList.isEmpty()) return false;

            //  worker's position
            int myIndex = -1;
            for (int i = 0; i < workerList.size(); i++) {
                String[] parts = workerList.get(i).split(",");
                if (parts[0].equals(workerId)) {
                    myIndex = i;
                    break;
                }
            }

            if (myIndex == -1) return false;

            int hash = Math.abs(key.hashCode());
            return (hash % workerList.size()) == myIndex;
        }
    }

    // Replicate PUT to next two workers
    private static void replicatePut(String tableName, String rowKey, String columnName, byte[] data) {
        synchronized (workerList) {
            if (workerList.size() <= 1) return;

            int myIndex = -1;
            for (int i = 0; i < workerList.size(); i++) {
                String[] parts = workerList.get(i).split(",");
                if (parts[0].equals(workerId)) {
                    myIndex = i;
                    break;
                }
            }

            if (myIndex == -1) return;

            // Replicate to next two workers
            for (int i = 1; i <= 2 && i < workerList.size(); i++) {
                int targetIndex = (myIndex + i) % workerList.size();
                String[] parts = workerList.get(targetIndex).split(",");
                String targetAddress = parts[1];

                try {
                    String url = "http://" + targetAddress + "/data/" + tableName + "/" + rowKey + "/" + columnName;
                    HTTP.doRequest("PUT", url, data);
                } catch (Exception e) {
                }
            }
        }
    }
}