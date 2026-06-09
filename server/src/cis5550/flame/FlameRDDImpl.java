package cis5550.flame;

import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Serializer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Vector;

public class FlameRDDImpl implements  FlameRDD {
    public String table_name;
    public KVSClient kvs;
    public FlameContextImpl context;

    public FlameRDDImpl(String table_name, FlameContextImpl context) {
        this.table_name = table_name;
        this.context = context;
        this.kvs = context.getKVS();
    }

    public List<String> collect() throws Exception {
        Iterator<Row> row_it = kvs.scan(table_name);
        ArrayList<String> values = new ArrayList<>();
        while (row_it.hasNext()) {
            values.add(row_it.next().get("value"));
        }
        return values;
    }

    public FlameRDD flatMap(StringToIterable lambda) throws Exception {
        byte[] serializedLambda = Serializer.objectToByteArray(lambda);
        String out_table = context.invokeOperation("rdd/flatMap", table_name, serializedLambda);
        FlameRDD result = new FlameRDDImpl(out_table, context);
        return result;
    }

    public FlamePairRDD mapToPair(StringToPair lambda) throws Exception {
        String out_table = context.invokeOperation("rdd/mapToPair", table_name, Serializer.objectToByteArray(lambda));
        return new FlamePairRDDImpl(out_table, context);
    }

    //EC
    public FlameRDD intersection(FlameRDD r) {
        return null;
    }

    public FlameRDD sample(double f) {
        return null;
    }

    public FlamePairRDD groupBy(StringToString lambda) {
        return null;
    }

    public int count() throws Exception {
        return kvs.count(table_name);
    }

    public void saveAsTable(String tableNameArg) throws Exception {
        kvs.rename(table_name, tableNameArg);
        table_name = tableNameArg;
    }

    public FlameRDD distinct() throws Exception {
        String out_table = context.invokeOperation("rdd/distinct", table_name, null);
        return new FlameRDDImpl(out_table, context);
    }

    public void destroy() throws Exception {

    }

    public Vector<String> take(int num) throws Exception {
        Iterator<Row> row_it = kvs.scan(table_name);
        Vector<String> values = new Vector<>();
        int counter = 0;
        while (row_it.hasNext() && counter < num) {
            values.add(row_it.next().get("value"));
            counter++;
        }
        return values;
    }

    public String fold(String zeroElement, FlamePairRDD.TwoStringsToString lambda) throws Exception {
        HashMap<String, String> extras = new HashMap<>();
        extras.put("zeroElement", zeroElement);
        String response = context.invokeOperation("rdd/fold", table_name, Serializer.objectToByteArray(lambda), extras);
        if (response == null) return zeroElement;
        return response;
    }

    public FlamePairRDD flatMapToPair(StringToPairIterable lambda) throws Exception {
        String out_table = context.invokeOperation("rdd/flatMapToPair", table_name, Serializer.objectToByteArray(lambda));
        return new FlamePairRDDImpl(out_table, context);
    }

    public FlameRDD filter(StringToBoolean lambda) throws Exception {
        return null;
    }

    public FlameRDD mapPartitions(IteratorToIterator lambda) throws Exception {
        return null;
    }
}