#!/usr/bin/env python3
# mapper.py — emits (path, 1) for every log line
import sys, re
 
PATTERN = re.compile(r'"GET (\S+) HTTP')
for line in sys.stdin:
    m = PATTERN.search(line)
    if m:
        print(f"{m.group(1)}\t1")
#!/usr/bin/env python3
# reducer.py — sums counts per path and prints the top 20
import sys
from collections import defaultdict
 
counts = defaultdict(int)
for line in sys.stdin:
    path, count = line.rstrip("\n").split("\t")
    counts[path] += int(count)
 
for path, c in sorted(counts.items(), key=lambda kv: -kv[1])[:20]:
    print(f"{path}\t{c}")
