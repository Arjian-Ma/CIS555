package cis5550.test;

import cis5550.kvs.KVSClient;
import cis5550.kvs.KVSClient.PutItem;
import cis5550.kvs.Row;

import java.util.ArrayList;
import java.util.List;

public class BatchingTest {
    public static void main(String[] args) throws Exception {
        // Connect to your KVS coordinator
        KVSClient kvs = new KVSClient("localhost:8000");

        String table = "testTable";

        // Batching with rows
        List<Row> rows = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            Row row = new Row("row" + i);
            row.put("col1", ("value" + i).getBytes());
            row.put("col2", ("more" + i).getBytes());
            rows.add(row);
        }

        // Batch put rows
        kvs.putRowBatch(table, rows);
        System.out.println("Batch row put completed.");

        // Batching with puts
        List<PutItem> items = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            items.add(new PutItem("row" + i, "col3", ("extra" + i).getBytes()));
            items.add(new PutItem("row" + i, "col4", ("data" + i).getBytes()));
        }

        kvs.putBatch(table, items);
        System.out.println("Batch PutItem put completed.");

    }
}
