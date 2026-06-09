# Compilation
First clear previous compilation
rm -rf server/bin/*
javac -d server/bin -cp server/bin \
  server/src/cis5550/tools/Hasher.java \
  server/src/cis5550/tools/HTTP.java \
  server/src/cis5550/tools/KeyEncoder.java \
  server/src/cis5550/tools/Logger.java \
  server/src/cis5550/tools/Partitioner.java \
  server/src/cis5550/tools/Serializer.java \
  server/src/cis5550/tools/SNIInspector.java \
  server/src/cis5550/tools/URLParser.java \
  server/src/cis5550/webserver/*.java \
  server/src/cis5550/generic/*.java \
  server/src/cis5550/kvs/*.java \
  server/src/cis5550/flame/*.java \
  server/src/cis5550/tools/Loader.java \
  server/src/cis5550/tools/BlacklistManager.java \
  server/src/cis5550/tools/CrawlerMonitor.java \
  server/src/cis5550/tools/SetupBlacklist.java \
  server/src/cis5550/tools/ManageBlacklist.java \
  server/src/cis5550/jobs/*.java

Create crawler jar every time change it
cd server/bin
jar cf ../../robust-crawler.jar cis5550/
cd ../..

# Robust Crawler Setup

## 1. Clear Previous Data (if needed)
rm -rf server/__worker/pt-crawl/
rm -rf server/__worker/hosts/
rm -rf server/__worker/pt-content-hashes/
rm -rf server/__worker/pt-domain-stats/
rm -rf server/__worker/pt-blacklist/

## 2. Start KVS and Flame Services
java -cp server/bin cis5550.kvs.Coordinator 8000
java -cp server/bin cis5550.kvs.Worker 8001 server/__worker localhost:8000
java -cp server/bin cis5550.flame.Coordinator 9000 localhost:8000

Flame 1 worker
java -cp server/bin cis5550.flame.Worker 9001 localhost:9000

Flame multiple workers
java -cp server/bin cis5550.flame.Worker 9001 localhost:9000
java -cp server/bin cis5550.flame.Worker 9002 localhost:9000 
java -cp server/bin cis5550.flame.Worker 9003 localhost:9000 

## 3. Setup Blacklist (recommended)
java -cp server/bin cis5550.tools.SetupBlacklist localhost:8000 pt-blacklist

## 4. Run Crawler

### Basic Crawler (original)
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 robust-crawler.jar cis5550.jobs.Crawler https://en.wikipedia.org/wiki/Web_crawler

### Robust Crawler (recommended)
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 robust-crawler.jar cis5550.jobs.RobustCrawler https://en.wikipedia.org/ pt-blacklist

### Improved Robust Crawler (best for Wikipedia)
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 robust-crawler.jar cis5550.jobs.ImprovedRobustCrawler https://en.wikipedia.org/wiki/Web_crawler pt-blacklist

### Alternative Test Sites (easier to crawl):
# Small academic site
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 robust-crawler.jar cis5550.jobs.ImprovedRobustCrawler http://www.cis.upenn.edu/ pt-blacklist

# News site (be careful with rate limits)
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 robust-crawler.jar cis5550.jobs.ImprovedRobustCrawler https://www.bbc.com/news pt-blacklist

## 5. Monitor Crawler Progress
java -cp server/bin cis5550.tools.CrawlerMonitor localhost:8000

# Crawler Features

## RobustCrawler Improvements:
- **Content Deduplication**: Detects and handles duplicate content using SHA-256 hashing
- **Blacklist Support**: Filters URLs using wildcard patterns (*.pdf, */admin/*, etc.)
- **Anchor Text Extraction**: Extracts and stores anchor text for better ranking
- **Spider Trap Protection**: Limits crawl depth and pages per domain
- **Better Error Handling**: Robust handling of malformed content and network issues
- **Domain Management**: Tracks and limits pages crawled per domain
- **Content Size Limits**: Prevents downloading oversized files
- **Enhanced Monitoring**: Detailed statistics and error reporting

## Key Limits:
- Max 20,000 pages per domain
- Max 16 levels deep per domain
- Max 10MB per page
- Max 2048 characters per URL

## Tables Created:
- `pt-crawl`: Main crawled pages (same as original)
- `pt-content-hashes`: Content deduplication tracking
- `pt-domain-stats`: Per-domain crawl statistics
- `pt-blacklist`: URL blacklist patterns (if used)
- `hosts`: Robots.txt cache and rate limiting (same as original)

# Troubleshooting

## Common Issues:

1. **Crawler gets stuck on Wikipedia**: Wikipedia has strict robots.txt and rate limits
   - Use ImprovedRobustCrawler which has better Wikipedia handling
   - Try alternative sites like academic or news sites
   - Check robots.txt: `curl https://en.wikipedia.org/robots.txt`

2. **Only seed page crawled**: Usually robots.txt blocking or rate limiting
   - Check hosts table: `java -cp server/bin DebugWikipedia localhost:8000`
   - Increase crawl delays in crawler code
   - Use smaller, less restrictive sites for testing

3. **Too many duplicates**: Content deduplication is working correctly

4. **Slow crawling**: Increase Flame workers or check robots.txt delays

5. **Memory issues**: Reduce MAX_PAGES_PER_DOMAIN or add more workers

6. **Network timeouts**: Increase timeout values in crawler code

## Monitoring Commands:

```bash
# View crawler statistics
java -cp server/bin cis5550.tools.CrawlerMonitor localhost:8000

# Check KVS tables
curl "http://localhost:8000/data/pt-crawl"
curl "http://localhost:8000/data/pt-domain-stats"

# Add custom blacklist pattern
java -cp server/bin cis5550.tools.BlacklistManager localhost:8000 pt-blacklist "*.example.com/*" "Blocked domain"
```

# Notes for fix 12/8
Indexer loads entire pages into memory during flatMaptoPair and no batching
RobustCrawler now uses sample() as suggested by spec (aggressive sampling)
Switching to string builder in pagerank
Flame worker.java now batch processes/flushing
IndexerOptimized has stop word filtering, word length filtering, some html tag removal, and fewer mem allocations, also page size limits