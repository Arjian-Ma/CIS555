package cis5550.flame;

import cis5550.kvs.*;
import cis5550.tools.Hasher;
import cis5550.tools.Serializer;
import static cis5550.webserver.Server.*;
import java.io.*;
import java.net.URLEncoder;
import java.util.*;

class Worker extends cis5550.generic.Worker {

  public static void main(String args[]) {
    if (args.length != 2) {
      System.err.println("Syntax: Worker <port> <coordinatorIP:port>");
      System.exit(1);
    }

    int port = Integer.parseInt(args[0]);
    String server = args[1];
    startPingThread(server, ""+port, port);
    final File myJAR = new File("__worker"+port+"-current.jar");

    port(port);

    post("/useJAR", (request,response) -> {
      FileOutputStream fos = new FileOutputStream(myJAR);
      fos.write(request.bodyAsBytes());
      fos.close();
      return "OK";
    });

    post("/rdd/flatMap", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");

      System.out.println("[WORKER " + port + "] Processing flatMap: " + in_table + " [" + fromKey + ", " + toKeyExclusive + "]");

      byte[] serialized_lambda = req.bodyAsBytes();

      FlameRDD.StringToIterable lambda = (FlameRDD.StringToIterable) Serializer.byteArrayToObject(serialized_lambda, myJAR);

      KVSClient kvs = new KVSClient(coordinator);

      Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);
      List<KVSClient.PutItem> puts = new ArrayList<>();
      final int BATCH_SIZE = 1000;
      int counter = 0;
      while (row_it.hasNext()) {
        Row row = row_it.next();
        String val = row.get("value");

        Iterable<String> op_res = lambda.op(val);
        if (op_res == null) {
          continue;
        }

        for (String item : op_res) {
          counter++;
          String hashKey = Hasher.hash(row.key() + ":" + counter);
          puts.add(new KVSClient.PutItem(hashKey, "value", item.getBytes()));
          
          if (puts.size() >= BATCH_SIZE) {
            kvs.putBatch(out_table, puts);
            puts.clear();
          }
        }
      }
      if (!puts.isEmpty()) {
        kvs.putBatch(out_table, puts);
      }
      System.out.println("[WORKER " + port + "] Processed " + counter + " items");
      return "OK";
    });

    post("/rdd/mapToPair", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");

      byte[] serialized_lambda = req.bodyAsBytes();

      FlameRDD.StringToPair lambda = null;
      try {
        lambda = (FlameRDD.StringToPair) Serializer.byteArrayToObject(serialized_lambda, myJAR);
      } catch (Exception e) {
        e.printStackTrace();
        res.status(500, "Internal Server Error");
        return "ERROR: " + e;
      }

      KVSClient kvs = new KVSClient(coordinator);

      int counter = 0;
      List<KVSClient.PutItem> puts = new ArrayList<>();
      final int BATCH_SIZE = 1000;
      try {
        Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);

        while (row_it.hasNext()) {
          Row row = row_it.next();
          String val = row.get("value");

          try {
            FlamePair op_res = lambda.op(val);
            if (op_res == null) {
              continue;
            }

            String key = op_res._1();
            String v = op_res._2();
            counter++;
            String column = row.key();
            puts.add(new KVSClient.PutItem(key, column, v.getBytes()));
            
            if (puts.size() >= BATCH_SIZE) {
              kvs.putBatch(out_table, puts);
              puts.clear();
            }
          } catch (Exception eRow) {
            eRow.printStackTrace();
          }
        }
        if (!puts.isEmpty()) {
          kvs.putBatch(out_table, puts);
        }
      } catch (Exception e) {
        e.printStackTrace();
        res.status(500, "Internal Server Error");
        return "ERROR: " + e;
      }
      return "OK";
    });

    post("/prdd/foldbyKey", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");

      byte[] serialized_lambda = req.bodyAsBytes();

      FlamePairRDD.TwoStringsToString lambda = (FlamePairRDD.TwoStringsToString) Serializer.byteArrayToObject(serialized_lambda, myJAR);

      String zeroElement = req.queryParams("zeroElement");

      KVSClient kvs = new KVSClient(coordinator);

      Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);
      List<KVSClient.PutItem> puts = new ArrayList<>();
      final int BATCH_SIZE = 1000;
      while(row_it.hasNext()) {
        Row row = row_it.next();
        String accumulator = zeroElement;

        for (String col : row.columns()) {
          String colValue = row.get(col);
          accumulator = lambda.op(accumulator, colValue);
        }
        puts.add(new KVSClient.PutItem(row.key(),"value",accumulator.getBytes()));
        
        if (puts.size() >= BATCH_SIZE) {
          kvs.putBatch(out_table, puts);
          puts.clear();
        }
      }
      if (!puts.isEmpty()) {
        kvs.putBatch(out_table, puts);
      }
      return "OK";
    });

    post("/context/fromTable", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");

      byte[] serialized_lambda = req.bodyAsBytes();

      FlameContext.RowToString lambda = (FlameContext.RowToString) Serializer.byteArrayToObject(serialized_lambda, myJAR);

      KVSClient kvs = new KVSClient(coordinator);

      Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);

      List<KVSClient.PutItem> puts = new ArrayList<>();
      final int BATCH_SIZE = 1000;

      while(row_it.hasNext()) {
        Row row = row_it.next();

        String str = lambda.op(row);

        if (str != null) {
          puts.add(new KVSClient.PutItem(row.key(), "value", str.getBytes()));
          
          if (puts.size() >= BATCH_SIZE) {
            kvs.putBatch(out_table, puts);
            puts.clear();
          }
        }
      }
      if (!puts.isEmpty()) {
        kvs.putBatch(out_table, puts);
      }
      return "OK";
    });

    post("/rdd/flatMapToPair", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");
      byte[] serialized_lambda = req.bodyAsBytes();
      FlameRDD.StringToPairIterable lambda = (FlameRDD.StringToPairIterable) Serializer.byteArrayToObject(serialized_lambda, myJAR);

      KVSClient kvs = new KVSClient(coordinator);
      Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);
      List<KVSClient.PutItem> puts = new ArrayList<>();
      final int BATCH_SIZE = 1000;

      int counter = 0;
      while(row_it.hasNext()) {
        Row row = row_it.next();
        String val = row.get("value");
        Iterable<FlamePair> op_res = lambda.op(val);
        if (op_res == null) continue;
        for (FlamePair pair : op_res) {
          String k = pair._1();
          String v = pair._2();
          counter++;
          String column = Hasher.hash(k + ":" + row.key() + ":" + counter);
          puts.add(new KVSClient.PutItem(k, column, v.getBytes()));
          
          if (puts.size() >= BATCH_SIZE) {
            kvs.putBatch(out_table, puts);
            puts.clear();
          }
        }
      }
      if (!puts.isEmpty()) {
        kvs.putBatch(out_table, puts);
      }
      return "OK";
    });

    post("/prdd/flatMap", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");
      byte[] serialized_lambda = req.bodyAsBytes();
      FlamePairRDD.PairToStringIterable lambda = (FlamePairRDD.PairToStringIterable) Serializer.byteArrayToObject(serialized_lambda, myJAR);

      KVSClient kvs = new KVSClient(coordinator);
      Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);
      List<KVSClient.PutItem> puts = new ArrayList<>();
      final int BATCH_SIZE = 1000;

      int counter = 0;
      while(row_it.hasNext()) {
        Row row = row_it.next();
        for (String col : row.columns()) {
          Iterable<String> op_res = lambda.op(new FlamePair(row.key(), row.get(col)));
          if (op_res == null) continue;
          for (String val : op_res) {
            counter++;
            String hashKey = Hasher.hash(row.key() + ":" + col + ":" + counter);
            puts.add(new KVSClient.PutItem(hashKey, "value", val.getBytes()));
            
            if (puts.size() >= BATCH_SIZE) {
              kvs.putBatch(out_table, puts);
              puts.clear();
            }
          }
        }
      }
      if (!puts.isEmpty()) {
        kvs.putBatch(out_table, puts);
      }
      return "OK";
    });

    post("/prdd/flatMapToPair", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");

      byte[] serialized_lambda = req.bodyAsBytes();

      FlamePairRDD.PairToPairIterable lambda = (FlamePairRDD.PairToPairIterable) Serializer.byteArrayToObject(serialized_lambda, myJAR);

      KVSClient kvs = new KVSClient(coordinator);

      Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);

      List<KVSClient.PutItem> puts = new ArrayList<>();
      final int BATCH_SIZE = 1000;

      int counter = 0;
      while(row_it.hasNext()) {
        Row row = row_it.next();

        for (String col : row.columns()) {
          String colValue = row.get(col);
          FlamePair inputPair = new FlamePair(row.key(), colValue);
          Iterable<FlamePair> op_res = lambda.op(inputPair);
          if (op_res == null) {
            continue;
          }

          for (FlamePair pair : op_res) {
            String k = pair._1();
            String v = pair._2();
            counter++;
            String column = Hasher.hash(row.key() + ":" + col + ":" + counter);
            puts.add(new KVSClient.PutItem(k, column, v.getBytes()));
            
            if (puts.size() >= BATCH_SIZE) {
              kvs.putBatch(out_table, puts);
              puts.clear();
            }
          }
        }
      }
      if (!puts.isEmpty()) {
        kvs.putBatch(out_table, puts);
      }
      return "OK";
    });

    post("/rdd/distinct", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");

      KVSClient kvs = new KVSClient(coordinator);

      Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);

      List<KVSClient.PutItem> puts = new ArrayList<>();
      final int BATCH_SIZE = 1000;
      while(row_it.hasNext()) {
        Row row = row_it.next();
        String val = row.get("value");

        if (val == null) continue;

        String outKey = Hasher.hash(val);
        puts.add(new KVSClient.PutItem(outKey, "value", val.getBytes()));
        
        if (puts.size() >= BATCH_SIZE) {
          kvs.putBatch(out_table, puts);
          puts.clear();
        }
      }
      if (!puts.isEmpty()) {
        kvs.putBatch(out_table, puts);
      }
      return "OK";
    });

    post("/prdd/join", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");
      String other = req.queryParams("other");

      KVSClient kvs = new KVSClient(coordinator);
      Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);
      List<KVSClient.PutItem> puts = new ArrayList<>();
      final int BATCH_SIZE = 1000;

      while(row_it.hasNext()) {
        Row row = row_it.next();
        String rowKey = row.key();
        Row other_row = kvs.getRow(other, rowKey);
        if (other_row == null) continue;
        for (String col1 : row.columns()) {
          for (String col2 : other_row.columns()) {
            String val1 = row.get(col1);
            String val2 = other_row.get(col2);
            String val = val1 + "," + val2;
            puts.add(new KVSClient.PutItem(rowKey, Hasher.hash(col1)+"+"+Hasher.hash(col2), val.getBytes()));
            
            if (puts.size() >= BATCH_SIZE) {
              kvs.putBatch(out_table, puts);
              puts.clear();
            }
          }
        }
      }
      if (!puts.isEmpty()) {
        kvs.putBatch(out_table, puts);
      }

      return "OK";
    });

    post("/rdd/fold", (req, res) -> {
      String in_table = req.queryParams("in_table");
      String out_table = req.queryParams("out_table");
      String coordinator = req.queryParams("coordinator");
      String fromKey = req.queryParams("fromKey");
      String toKeyExclusive = req.queryParams("toKeyExclusive");
      byte[] serialized_lambda = req.bodyAsBytes();
      FlamePairRDD.TwoStringsToString lambda = (FlamePairRDD.TwoStringsToString) Serializer.byteArrayToObject(serialized_lambda, myJAR);
      String zeroElement = req.queryParams("zeroElement");

      KVSClient kvs = new KVSClient(coordinator);
      Iterator<Row> row_it = kvs.scan(in_table, fromKey, toKeyExclusive);

      String accumulator = zeroElement;
      while(row_it.hasNext()) {
        Row row = row_it.next();
        String val = row.get("value");
        if (val == null) continue;
        accumulator = lambda.op(accumulator, val);
      }

      return "foldres:"+accumulator;
    });
  }
  }
