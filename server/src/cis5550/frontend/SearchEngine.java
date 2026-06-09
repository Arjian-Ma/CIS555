package cis5550.frontend;

import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Stemmer;
import cis5550.tools.StopWords;
import cis5550.webserver.Server;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class SearchEngine {

    private static KVSClient kvs;
    private static final int PORT = 8080;
    private static final int MAX_RESULTS = 20;

    public static void main(String[] args) {
        if (args.length < 1) {
            System.out.println("Usage: java SearchEngine <kvs-coordinator-address>");
            System.exit(1);
        }

        String kvsCoordinator = args[0];
        kvs = new KVSClient(kvsCoordinator);

        Server.port(PORT);
        setupRoutes();

        System.out.println("Search Engine running on " + PORT);
    }

    private static void setupRoutes() {
        Server.staticFiles.location("public");

        Server.get("/", (req, res) -> {
            res.type("text/html");
            try {
                return new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get("public/index.html")));
            } catch (Exception e) {
                return "Error loading index.html";
            }
        });

        Server.get("/search", (req, res) -> {
            String query = req.queryParams("q");
            boolean debug = req.queryParams("debug") != null;

            if (query == null || query.trim().isEmpty()) {
                res.redirect("/", 302);
                return "";
            }

            res.type("text/html");
            return performSearch(query.trim(), debug);
        });

        Server.get("/health", (req, res) -> {
            res.type("text/plain");
            return "OK";
        });
    }

    private static String performSearch(String query, boolean debug) {
        long startTime = System.currentTimeMillis();

        List<String> terms = preprocessQuery(query);
        System.out.println("DEBUG: Query '" + query + "' preprocessed to terms: " + terms);

        if (terms.isEmpty()) {
            return getResultsPage(query, Collections.emptyList(), 0, debug);
        }

        Map<String, String> indexEntries = lookupIndexEntries(terms);
        System.out.println("found " + indexEntries.size() + " index entries");

        Map<String, SearchResult> results = computeScores(terms, indexEntries);
        enrichWithPageRank(results);

        List<SearchResult> rankedResults = rankResults(results);

        long duration = System.currentTimeMillis() - startTime;

        return getResultsPage(query, rankedResults.subList(0, Math.min(MAX_RESULTS, rankedResults.size())), duration, debug);
    }

    private static List<String> preprocessQuery(String query) {
        String cleaned = query.toLowerCase().replaceAll("[^a-z0-9]+", " ");
        String[] words = cleaned.split("\\s+");

        return Arrays.stream(words)
                .filter(w -> !w.isEmpty() && !StopWords.isStopWord(w))
                .map(Stemmer::stem)
                .filter(w -> !w.isEmpty())
                .collect(Collectors.toList());
    }    private static Map<String, String> lookupIndexEntries(List<String> terms) {
        Map<String, String> entries = new ConcurrentHashMap<>();
        ExecutorService executor = Executors.newFixedThreadPool(Math.min(terms.size(), 10));

        List<Future<?>> futures = terms.stream()
                .map(term -> executor.submit(() -> {
                    try {
                        System.out.println("DEBUG: Looking up term '" + term + "' in table 'pt-index'");
                        Row row = kvs.getRow("pt-index", term);
                        if (row != null) {
                            System.out.println("DEBUG: Row found for term '" + term + "', columns: " + String.join(", ", row.columns()));
                            String urls = row.get("value");
                            if (urls != null) {
                                System.out.println("DEBUG: Found " + urls.split(",").length + " URLs for term '" + term + "'");
                                entries.put(term, urls);
                            } else {
                                System.out.println("DEBUG: No 'value' column for term '" + term + "'");
                            }
                        } else {
                            System.out.println("DEBUG: No row found for term '" + term + "'");
                        }
                    } catch (Exception e) {
                        System.err.println("Error looking up term: " + term + " - " + e.getMessage());
                        e.printStackTrace();
                    }
                }))
                .collect(Collectors.toList());

        futures.forEach(f -> {
            try {
                f.get();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        executor.shutdown();
        return entries;
    }

    private static Map<String, SearchResult> computeScores(List<String> terms, Map<String, String> indexEntries) {
        Map<String, SearchResult> results = new HashMap<>();

        int totalDocs = getTotalDocCount();
        if (totalDocs == 0) totalDocs = 1000;

        for (Map.Entry<String, String> entry : indexEntries.entrySet()) {
            String term = entry.getKey();
            String urlList = entry.getValue();

            if (urlList == null || urlList.isEmpty()) continue;

            String[] urls = urlList.split(",");
            double idf = Math.log((double) totalDocs / urls.length);

            for (String url : urls) {
                url = url.trim();
                if (url.isEmpty()) continue;

                SearchResult result = results.computeIfAbsent(url, u -> new SearchResult(u));
                result.addTerm(term, 1.0, idf);
            }
        }

        return results;
    }

    private static void enrichWithPageRank(Map<String, SearchResult> results) {
        ExecutorService executor = Executors.newFixedThreadPool(10);

        List<Future<?>> futures = results.values().stream()
                .map(result -> executor.submit(() -> {
                    try {
                        String urlHash = cis5550.tools.Hasher.hash(result.url);

                        // Get PageRank
                        Row rankRow = kvs.getRow("pt-pageranks", urlHash);
                        if (rankRow != null) {
                            String rankStr = rankRow.get("rank");
                            if (rankStr != null) {
                                result.pageRank = Double.parseDouble(rankStr);
                            }
                        }

                        // Get page content and metadata from pt-crawl
                        Row crawlRow = kvs.getRow("pt-crawl", urlHash);
                        if (crawlRow != null) {
                            String page = crawlRow.get("page");
                            if (page != null) {
                                result.title = extractTitle(page);
                                result.snippet = generateSnippet(page, result.matchedTerms);
                                
                                // Check if any matched terms appear in title
                                if (result.title != null) {
                                    String lowerTitle = result.title.toLowerCase();
                                    for (String term : result.matchedTerms) {
                                        if (lowerTitle.contains(term.toLowerCase())) {
                                            result.titleMatch = true;
                                            break;
                                        }
                                    }
                                }
                                
                                // Calculate position bonus (terms near start of document)
                                result.positionBonus = calculatePositionBonus(page, result.matchedTerms);
                            }

                            // Count incoming anchor text
                            result.anchorTextCount = countAnchorColumns(crawlRow);
                        }
                    } catch (Exception e) {
                        // Silently fail
                    }
                }))
                .collect(Collectors.toList());

        futures.forEach(f -> {
            try {
                f.get();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        executor.shutdown();
    }

    private static String extractTitle(String html) {
        if (html == null || html.isEmpty()) return null;

        // Try to extract <title> tag
        int titleStart = html.toLowerCase().indexOf("<title");
        if (titleStart != -1) {
            int contentStart = html.indexOf('>', titleStart) + 1;
            int contentEnd = html.toLowerCase().indexOf("</title>", contentStart);
            if (contentEnd != -1 && contentStart < contentEnd) {
                String title = html.substring(contentStart, contentEnd).trim();
                // Strip HTML tags if any
                title = title.replaceAll("<[^>]+>", "");
                // Decode HTML entities
                title = decodeHtmlEntities(title);
                return title.isEmpty() ? null : truncate(title, 100);
            }
        }

        // Fallback: try h1
        int h1Start = html.toLowerCase().indexOf("<h1");
        if (h1Start != -1) {
            int contentStart = html.indexOf('>', h1Start) + 1;
            int contentEnd = html.toLowerCase().indexOf("</h1>", contentStart);
            if (contentEnd != -1 && contentStart < contentEnd) {
                String h1 = html.substring(contentStart, contentEnd).trim();
                h1 = h1.replaceAll("<[^>]+>", "");
                h1 = decodeHtmlEntities(h1);
                return h1.isEmpty() ? null : truncate(h1, 100);
            }
        }

        return null;
    }

    private static String generateSnippet(String html, Set<String> terms) {
        if (html == null || html.isEmpty()) return "";

        // Remove script and style tags
        String text = html.replaceAll("(?i)<script[^>]*>.*?</script>", " ");
        text = text.replaceAll("(?i)<style[^>]*>.*?</style>", " ");

        // Remove all HTML tags
        text = text.replaceAll("<[^>]+>", " ");

        // Decode HTML entities
        text = decodeHtmlEntities(text);

        // Clean whitespace
        text = text.replaceAll("\\s+", " ").trim();

        if (text.isEmpty()) return "";

        // Try to find a sentence with the search terms
        String[] sentences = text.split("[.!?]+");
        for (String sentence : sentences) {
            String lower = sentence.toLowerCase();
            for (String term : terms) {
                if (lower.contains(term.toLowerCase())) {
                    return truncate(sentence.trim(), 200);
                }
            }
        }

        // Fallback: return first part of text
        return truncate(text, 200);
    }

    private static int countAnchorColumns(Row row) {
        if (row == null) return 0;
        int count = 0;
        for (String col : row.columns()) {
            if (col.startsWith("anchor:")) {
                count++;
            }
        }
        return count;
    }

    private static double calculatePositionBonus(String html, Set<String> terms) {
        if (html == null || html.isEmpty() || terms.isEmpty()) return 0.0;
        
        // Remove HTML tags to get plain text
        String text = html.replaceAll("<[^>]+>", " ").toLowerCase();
        
        // Only look at first 1000 characters for efficiency
        int searchLength = Math.min(text.length(), 1000);
        String earlyText = text.substring(0, searchLength);
        
        double bonus = 0.0;
        for (String term : terms) {
            int pos = earlyText.indexOf(term.toLowerCase());
            if (pos != -1) {
                // Earlier positions get higher bonuses (max 1.0 at position 0)
                bonus += Math.max(0, 1.0 - (pos / 1000.0));
            }
        }
        
        return bonus;
    }

    private static String decodeHtmlEntities(String text) {
        if (text == null) return "";
        return text.replace("&amp;", "&")
                   .replace("&lt;", "<")
                   .replace("&gt;", ">")
                   .replace("&quot;", "\"")
                   .replace("&#39;", "'")
                   .replace("&nbsp;", " ");
    }

    private static List<SearchResult> rankResults(Map<String, SearchResult> results) {
        return results.values().stream()
                .peek(SearchResult::computeFinalScore)
                .sorted((a, b) -> Double.compare(b.finalScore, a.finalScore))
                .collect(Collectors.toList());
    }

    private static int getTotalDocCount() {
        try {
            Iterator<Row> iter = kvs.scan("pt-crawl");
            int count = 0;
            while (iter.hasNext()) {
                iter.next();
                count++;
                if (count > 10000) break;
            }
            return count;
        } catch (Exception e) {
            return 1000;
        }
    }

    private static String getResultsPage(String query, List<SearchResult> results, long duration, boolean debug) {
        try {
            String template = new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get("public/results.html")));
            template = template.replace("{{QUERY}}", escapeHtml(query));
            template = template.replace("{{QUERY_VAL}}", escapeHtml(query));
            template = template.replace("{{STATS}}", "About " + results.size() + " results (" + duration + " ms)");

            StringBuilder resultsHtml = new StringBuilder();
            if (results.isEmpty()) {
                resultsHtml.append("<p>No results found for <b>").append(escapeHtml(query)).append("</b></p>\n");
            } else {
                for (SearchResult result : results) {
                    resultsHtml.append("<div class=\"result\">\n");

                    // Display title (or URL as fallback)
                    String displayTitle = result.title != null ? result.title : truncate(result.url, 80);
                    resultsHtml.append("    <a href=\"").append(escapeHtml(result.url)).append("\" class=\"result-title\">");
                    resultsHtml.append(escapeHtml(displayTitle)).append("</a><br>\n");

                    // Display URL
                    resultsHtml.append("    <div class=\"result-url\">").append(escapeHtml(result.url)).append("</div>\n");

                    // Display snippet
                    if (result.snippet != null && !result.snippet.isEmpty()) {
                        resultsHtml.append("    <div class=\"result-snippet\">").append(escapeHtml(result.snippet)).append("</div>\n");
                    }

                    if (debug) {
                        resultsHtml.append("    <div class=\"debug\">\n");
                        resultsHtml.append("        TF-IDF: ").append(String.format("%.4f", result.tfidfScore)).append(" | ");
                        resultsHtml.append("PageRank: ").append(String.format("%.6f", result.pageRank)).append(" | ");
                        resultsHtml.append("Anchors: ").append(result.anchorTextCount).append(" | ");
                        resultsHtml.append("Title Match: ").append(result.titleMatch).append(" | ");
                        resultsHtml.append("Position: ").append(String.format("%.2f", result.positionBonus)).append(" | ");
                        resultsHtml.append("Final Score: ").append(String.format("%.4f", result.finalScore)).append("<br>\n");
                        resultsHtml.append("        Terms: ").append(result.matchedTerms).append("\n");
                        resultsHtml.append("    </div>\n");
                    }

                    resultsHtml.append("</div>\n");
                }
            }

            return template.replace("{{RESULTS}}", resultsHtml.toString());

        } catch (Exception e) {
            return "Error loading results template: " + e.getMessage();
        }
    }

    private static String escapeHtml(String text) {
        if (text == null) return "";
        return text.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&#39;");
    }

    private static String truncate(String text, int maxLength) {
        if (text.length() <= maxLength) return text;
        return text.substring(0, maxLength) + "...";
    }

    static class SearchResult {
        String url;
        String title;
        String snippet;
        double tfidfScore = 0.0;
        double pageRank = 1.0;
        int anchorTextCount = 0;
        double finalScore = 0.0;
        Set<String> matchedTerms = new HashSet<>();
        boolean titleMatch = false;
        double positionBonus = 0.0;

        SearchResult(String url) {
            this.url = url;
        }

        void addTerm(String term, double tf, double idf) {
            this.tfidfScore += tf * idf;
            this.matchedTerms.add(term);
        }

        void computeFinalScore() {
            // Normalize PageRank (log scale)
            double normalizedPageRank = Math.log(1 + pageRank * 1000);

            // Anchor text boost (pages with more incoming links rank higher)
            double anchorBoost = Math.log(1 + anchorTextCount) * 0.5;

            // Term match bonus
            double termBonus = 1 + (0.1 * matchedTerms.size());
            
            // Title match bonus (significant boost if query terms in title)
            double titleBoost = titleMatch ? 2.0 : 0.0;

            // Weighted combination
            this.finalScore = (0.5 * tfidfScore) +
                             (0.3 * normalizedPageRank) +
                             (0.1 * anchorBoost) +
                             (0.05 * positionBonus) +
                             (0.05 * titleBoost);

            this.finalScore *= termBonus;
        }
    }
}