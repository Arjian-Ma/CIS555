package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.flame.FlamePair;
import cis5550.flame.FlamePairRDD;
import cis5550.kvs.Row;
import cis5550.tools.Stemmer;
import cis5550.tools.StopWords;
import java.util.*;

public class Indexer {
    private static final String SEP = "\u0001";
    private static final int MIN_WORD_LENGTH = 2;
    private static final int MAX_WORD_LENGTH = 50;
    private static final int MAX_URLS_PER_WORD = 1000;

    public static void run(FlameContext ctx, String[] args) throws Exception{
        ctx.output("Starting optimized indexer...\n");

        // Process directly from table with minimal memory footprint
        FlamePairRDD wordUrlPairs = ctx.fromTable("pt-crawl", (Row row) -> {
            String url = row.get("url");
            String page = row.get("page");

            if (url == null || page == null || page.isEmpty()) {
                return null;
            }

            // Quick size check to avoid processing huge pages
            if (page.length() > 5_000_000) {
                return null;
            }

            // Extract words with minimal allocations
            Set<String> uniqueWords = extractWords(page);
            
            if (uniqueWords.isEmpty()) {
                return null;
            }

            // Encode as single string to reduce memory
            StringBuilder sb = new StringBuilder();
            for (String word : uniqueWords) {
                if (sb.length() > 0) sb.append(",");
                sb.append(word);
            }
            return sb.toString() + SEP + url;
        }).flatMapToPair((String s) -> {
            if (s == null) return Collections.emptyList();
            int sep = s.lastIndexOf(SEP);
            if (sep < 0) return Collections.emptyList();
            
            String words = s.substring(0, sep);
            String url = s.substring(sep + 1);
            
            if (words.isEmpty() || url.isEmpty()) return Collections.emptyList();
            
            List<FlamePair> out = new ArrayList<>();
            for (String word : words.split(",")) {
                if (!word.isEmpty()) {
                    out.add(new FlamePair(word, url));
                }
            }
            return out;
        });

        ctx.output("Extracted word-URL pairs, now aggregating...\n");

        // Optimized fold with duplicate detection and URL cap
        FlamePairRDD inverted = wordUrlPairs.foldByKey("", (String acc, String url) -> {
            if (url == null || url.isEmpty()) return acc;
            if (acc == null || acc.isEmpty()) return url;
            
            // Check if we've already hit the cap
            int urlCount = acc.isEmpty() ? 0 : acc.split(",").length;
            if (urlCount >= MAX_URLS_PER_WORD) {
                return acc;  // Skip adding more URLs
            }
            
            // Fast duplicate check using contains
            String searchPattern = "," + url + ",";
            String accWithCommas = "," + acc + ",";
            if (accWithCommas.contains(searchPattern)) {
                return acc;
            }
            
            return acc + "," + url;
        });

        inverted.saveAsTable("pt-index");
        ctx.output("Indexing completed. Saved to pt-index\n");
    }

    private static Set<String> extractWords(String page) {
        Set<String> words = new HashSet<>();
        
        // Remove HTML tags efficiently
        StringBuilder text = new StringBuilder();
        boolean inTag = false;
        for (int i = 0; i < page.length(); i++) {
            char c = page.charAt(i);
            if (c == '<') {
                inTag = true;
            } else if (c == '>') {
                inTag = false;
                text.append(' ');
            } else if (!inTag) {
                text.append(c);
            }
        }
        
        // Extract words
        String content = text.toString().toLowerCase();
        StringBuilder word = new StringBuilder();
        
        for (int i = 0; i < content.length(); i++) {
            char c = content.charAt(i);
            if (Character.isLetterOrDigit(c)) {
                word.append(c);
            } else {
                if (word.length() >= MIN_WORD_LENGTH && word.length() <= MAX_WORD_LENGTH) {
                    String w = word.toString();
                    if (!StopWords.isStopWord(w)) {
                        String stemmed = Stemmer.stem(w);
                        words.add(stemmed);
                    }
                }
                word.setLength(0);
            }
        }
        
        // Don't forget last word
        if (word.length() >= MIN_WORD_LENGTH && word.length() <= MAX_WORD_LENGTH) {
            String w = word.toString();
            if (!StopWords.isStopWord(w)) {
                String stemmed = Stemmer.stem(w);
                words.add(stemmed);
            }
        }
        
        return words;
    }
}