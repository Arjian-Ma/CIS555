package cis5550.flame;

import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Serializer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;

public class FlamePairRDDImpl implements FlamePairRDD {
    public String table_name;
    public KVSClient kvs;
    public FlameContextImpl context;

    public FlamePairRDDImpl(String table_name, FlameContextImpl context) {
        this.table_name = table_name;
        this.context = context;
        this.kvs = context.getKVS();
    }


    public List<FlamePair> collect() throws Exception {
        Iterator<Row> row_it = kvs.scan(table_name);
        ArrayList<FlamePair> values = new ArrayList<>();
        while (row_it.hasNext()) {
            Row row = row_it.next();
            for (String col : row.columns()) {
                values.add(new FlamePair(row.key(), row.get(col)));
            }
        }
        return values;
    }

    public FlamePairRDD foldByKey(String zeroElement, TwoStringsToString lambda) throws Exception {
        HashMap<String, String> extras = new HashMap<>();
        extras.put("zeroElement", zeroElement);
        String out_table = context.invokeOperation("prdd/foldbyKey", table_name, Serializer.objectToByteArray(lambda), extras);
        return new FlamePairRDDImpl(out_table, context);
    }

    public void saveAsTable(String tableNameArg) throws Exception {
        kvs.rename(table_name, tableNameArg);
        table_name = tableNameArg;
    }

    public FlameRDD flatMap(PairToStringIterable lambda) throws Exception {
        String out_table = context.invokeOperation("prdd/flatMap", table_name, Serializer.objectToByteArray(lambda));
        return new FlameRDDImpl(out_table, context);
    }

    public void destroy() throws Exception {

    }

    public FlamePairRDD flatMapToPair(PairToPairIterable lambda) throws Exception {
        String out_table = context.invokeOperation("prdd/flatMapToPair", table_name, Serializer.objectToByteArray(lambda));
        return new FlamePairRDDImpl(out_table, context);
    }

    public FlamePairRDD join(FlamePairRDD other) throws Exception {
        HashMap<String, String> extras = new HashMap<>();
        FlamePairRDDImpl other_ = (FlamePairRDDImpl) other;
        extras.put("other", other_.table_name);
        String out_table = context.invokeOperation("prdd/join", table_name, null, extras);
        return new FlamePairRDDImpl(out_table, context);
    }

    public FlamePairRDD cogroup(FlamePairRDD other) throws Exception {
        return null;
    }
}