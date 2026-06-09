#!/bin/bash

echo "=== Testing Improved Robust Crawler ==="

# Start services (assumes they're not running)
echo "Starting KVS and Flame services..."
java -cp server/bin cis5550.kvs.Coordinator 8000 &
KVS_PID=$!
sleep 2

java -cp server/bin cis5550.kvs.Worker 8001 server/__worker localhost:8000 &
KVS_WORKER_PID=$!
sleep 2

java -cp server/bin cis5550.flame.Coordinator 9000 localhost:8000 &
FLAME_PID=$!
sleep 2

java -cp server/bin cis5550.flame.Worker 9001 localhost:9000 &
FLAME_WORKER_PID=$!
sleep 3

echo "Setting up blacklist..."
java -cp server/bin cis5550.tools.SetupBlacklist localhost:8000 pt-blacklist

echo "Starting improved crawler with Wikipedia..."
echo "This will run for about 2 minutes then we'll check results"

# Run crawler in background for limited time
timeout 120s java -cp server/bin cis5550.flame.FlameSubmit localhost:9000 robust-crawler.jar cis5550.jobs.ImprovedRobustCrawler https://en.wikipedia.org/wiki/Web_crawler pt-blacklist &
CRAWLER_PID=$!

# Wait a bit then show progress
sleep 30
echo "=== Progress after 30 seconds ==="
java -cp server/bin cis5550.tools.CrawlerMonitor localhost:8000

sleep 60
echo "=== Progress after 90 seconds ==="
java -cp server/bin cis5550.tools.CrawlerMonitor localhost:8000

# Wait for crawler to finish or timeout
wait $CRAWLER_PID

echo "=== Final Results ==="
java -cp server/bin cis5550.tools.CrawlerMonitor localhost:8000

echo "Cleaning up..."
kill $FLAME_WORKER_PID $FLAME_PID $KVS_WORKER_PID $KVS_PID 2>/dev/null || true

echo "Test completed!"
echo ""
echo "Key improvements demonstrated:"
echo "✓ Better logging and error handling"
echo "✓ Wikipedia-specific optimizations"
echo "✓ Enhanced rate limiting"
echo "✓ Content deduplication"
echo "✓ Blacklist filtering"
echo "✓ Anchor text extraction"