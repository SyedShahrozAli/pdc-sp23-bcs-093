import re
from collections import Counter, defaultdict

LOG_RE = re.compile(r'^(\S+) \S+ \S+ \[[^\]]+\] "\S+ (\S+) \S+" (\d{3}) (\d+)')


def parse_line(line: str):
    m = LOG_RE.match(line)
    if not m:
        return None
    ip, path, status_s, size_s = m.groups()
    return ip, path, int(status_s), int(size_s)


def process_chunk(lines):
    status_counts = Counter()
    path_counts = Counter()
    ip_requests = Counter()
    ip_bytes = Counter()
    matched = 0

    for line in lines:
        rec = parse_line(line)
        if rec is None:
            continue
        ip, path, status, size = rec
        matched += 1
        cls = f"{status // 100}xx"
        status_counts[cls] += 1
        path_counts[path] += 1
        ip_requests[ip] += 1
        ip_bytes[ip] += size

    return {
        "total_lines": len(lines),
        "matched_lines": matched,
        "status_classes": dict(status_counts),
        "path_counts": dict(path_counts),
        "ip_requests": dict(ip_requests),
        "ip_bytes": dict(ip_bytes),
    }


def merge_partials(partials):
    status_counts = Counter()
    path_counts = Counter()
    ip_requests = Counter()
    ip_bytes = Counter()
    total_lines = 0
    matched_lines = 0

    for p in partials:
        total_lines += p["total_lines"]
        matched_lines += p["matched_lines"]
        status_counts.update(p["status_classes"])
        path_counts.update(p["path_counts"])
        ip_requests.update(p["ip_requests"])
        ip_bytes.update(p["ip_bytes"])

    top_ip, top_ip_reqs = ip_requests.most_common(1)[0] if ip_requests else ("", 0)
    return {
        "total_lines": total_lines,
        "matched_lines": matched_lines,
        "status_classes": dict(sorted(status_counts.items())),
        "top_ip": {"ip": top_ip, "requests": top_ip_reqs},
        "top_paths": path_counts.most_common(20),
        "ip_bytes_top10": ip_bytes.most_common(10),
    }