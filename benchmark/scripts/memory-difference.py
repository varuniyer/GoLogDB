# Usage: memory-difference.py BEFORE AFTER PSSFILE SUMMARY, where SUMMARY holds go-ycsb's TOTAL:count:ops:p50:p99 field.
import json, sys
before, after = (json.load(open(path)) for path in sys.argv[1:3])
garbage_collection, user = after["GCCPU"] - before["GCCPU"], after["UserCPU"] - before["UserCPU"]
print("alloc_per_op=%.0f gc_share=%.1f numgc=%d pss_peak_mb=%.0f" % (
    (after["TotalAlloc"] - before["TotalAlloc"]) / next(int(field.split(":")[1]) for field in sys.argv[4].split() if field.startswith("TOTAL:")),
    garbage_collection / max(garbage_collection + user, 1e-9) * 100, after["NumGC"] - before["NumGC"], max(int(line) for line in open(sys.argv[3]) if line.strip()) / 1024))
