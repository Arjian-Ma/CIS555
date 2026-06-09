## Compilation

### Clear Previous Build

```bash
rm -rf server/bin/*
```

### Compile All Components

```bash
javac -d server/bin -cp server/bin \
  server/src/cis5550/tools/Hasher.java \
  server/src/cis5550/tools/HTTP.java \
  server/src/cis5550/tools/KeyEncoder.java \
  server/src/cis5550/tools/Logger.java \
  server/src/cis5550/tools/Partitioner.java \
  server/src/cis5550/tools/Serializer.java \
  server/src/cis5550/tools/SNIInspector.java \
  server/src/cis5550/tools/URLParser.java \
  server/src/cis5550/tools/Stemmer.java \
  server/src/cis5550/tools/StopWords.java \
  server/src/cis5550/webserver/*.java \
  server/src/cis5550/generic/*.java \
  server/src/cis5550/kvs/*.java \
  server/src/cis5550/flame/*.java \
  server/src/cis5550/tools/Loader.java \
  server/src/cis5550/tools/BlacklistManager.java \
  server/src/cis5550/tools/CrawlerMonitor.java \
  server/src/cis5550/tools/SetupBlacklist.java \
  server/src/cis5550/tools/ManageBlacklist.java \
  server/src/cis5550/frontend/SearchEngine.java \
  server/src/cis5550/jobs/*.java
```

### Create Job JARs

```bash
mkdir -p jobs

jar cf jobs/crawler.jar       -C server/bin cis5550
jar cf jobs/robust-crawler.jar -C server/bin cis5550
jar cf jobs/improved-crawler.jar -C server/bin cis5550
jar cf jobs/indexer.jar -C server/bin cis5550
jar cf jobs/pagerank.jar -C server/bin cis5550
```

---

## Setup and Deployment

### 1. Clear Previous Data (Optional)

```bash
rm -rf server/__worker/pt-crawl/
rm -rf server/__worker/hosts/
rm -rf server/__worker/pt-content-hashes/
rm -rf server/__worker/pt-domain-stats/
rm -rf server/__worker/pt-blacklist/
```

### 2. Start Infrastructure Services

#### KVS Coordinator

```bash
java -cp server/bin cis5550.kvs.Coordinator 8000
```

#### KVS Worker

```bash
java -cp server/bin cis5550.kvs.Worker 8001 server/__worker localhost:8000
```

#### Flame Coordinator

```bash
java -cp server/bin cis5550.flame.Coordinator 9000 localhost:8000
```

#### Flame Worker(s)

Single worker:

```bash
java -cp server/bin cis5550.flame.Worker 9001 localhost:9000
```

Multiple workers:

```bash
java -cp server/bin cis5550.flame.Worker 9001 localhost:9000
java -cp server/bin cis5550.flame.Worker 9002 localhost:9000
java -cp server/bin cis5550.flame.Worker 9003 localhost:9000
```

### 3. Setup Blacklist (Recommended)

```bash
java -cp server/bin cis5550.tools.SetupBlacklist localhost:8000 pt-blacklist
```

---

## Running Crawlers

### Basic Crawler

```bash
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 jobs/crawler.jar cis5550.jobs.Crawler https://en.wikipedia.org/wiki/Web_crawler
```

### Robust Crawler (Recommended)

```bash
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 jobs/robust-crawler.jar cis5550.jobs.RobustCrawler https://en.wikipedia.org/wiki/Web_crawler pt-blacklist
```

### Improved Robust Crawler (Best for Wikipedia)

```bash
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 jobs/improved-crawler.jar cis5550.jobs.ImprovedRobustCrawler https://en.wikipedia.org/wiki/Web_crawler pt-blacklist
```

### Alternative Test Sites

**Small Academic Site:**

```bash
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 jobs/improved-crawler.jar cis5550.jobs.ImprovedRobustCrawler http://www.cis.upenn.edu/ pt-blacklist
```

**News Site (use with caution regarding rate limits):**

```bash
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 jobs/improved-crawler.jar cis5550.jobs.ImprovedRobustCrawler https://www.bbc.com/news pt-blacklist
```

---

## Running Indexer and PageRank

### Indexer

```bash
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 jobs/indexer.jar cis5550.jobs.Indexer
```

### PageRank

```bash
java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 jobs/pagerank.jar cis5550.jobs.PageRank 0.01
```

**Arguments:**

* `0.01` - Convergence threshold (smaller = more accurate but slower)

---

## Running Search Engine

```bash
java -cp server/bin cis5550.frontend.SearchEngine localhost:8000
```

Then open in browser:

* **Main:** [http://localhost:8080](http://localhost:8080)
* **Debug mode:** [http://localhost:8080/search?q=your+query&debug=true](http://localhost:8080/search?q=your+query&debug=true)

---

## Monitoring

### Crawler Progress Monitor

```bash
java -cp server/bin cis5550.tools.CrawlerMonitor localhost:8000
```

### Check KVS Tables

```bash
curl "http://localhost:8001/data/pt-crawl"
curl "http://localhost:8001/data/pt-domain-stats"
```

### Manage Blacklist

```bash
java -cp server/bin cis5550.tools.BlacklistManager localhost:8000 pt-blacklist "*.example.com/*" "Blocked domain"
```

---

## Crawler Features

### RobustCrawler Improvements

* Content Deduplication (SHA-256 hashing)
* Blacklist filtering with wildcard patterns
* Anchor text extraction
* Protection against spider traps
* Improved error handling
* Domain-based rate limiting and statistics
* Content size limits
* Enhanced monitoring capabilities

### Key Limits

| Limit                | Value           |
| -------------------- | --------------- |
| Max pages per domain | 20,000          |
| Max depth per domain | 16 levels       |
| Max page size        | 10 MB           |
| Max URL length       | 2048 characters |

### Tables Created

| Table               | Description                     |
| ------------------- | ------------------------------- |
| `pt-crawl`          | Main crawled pages              |
| `pt-content-hashes` | Deduplication hashes            |
| `pt-domain-stats`   | Statistics per domain           |
| `pt-blacklist`      | Blacklist rules                 |
| `hosts`             | Robots.txt and rate-limit cache |

---

## Troubleshooting

### Common Issues

1. **Crawler gets stuck on Wikipedia**

   * Use ImprovedRobustCrawler
   * Test on smaller academic sites
   * Check robots.txt: `curl https://en.wikipedia.org/robots.txt`

2. **Only seed page crawled**

   * Check robots.txt restrictions
   * Increase crawl delays

3. **Too many duplicates**

   * Normal when deduplication is active

4. **Slow crawling**

   * Add more Flame workers
   * Check network/robots delays

5. **Memory issues**

   * Reduce domain limits
   * Add more workers

6. **Network timeouts**

   * Increase timeout settings

---

## Architecture Overview

### System Components

1. **KVS** – Distributed key-value data storage
2. **Flame** – Distributed compute engine
3. **Crawler Jobs** – Multiple crawler versions

### Data Flow

```
Seed URL → Flame Worker → Crawl Page → Extract Links → Store in KVS → Queue New URLs
                                     ↓
                           Check Blacklist & Dedup
                                     ↓
                           Update Domain Stats
```
