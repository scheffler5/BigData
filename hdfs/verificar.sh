#!/bin/bash
# Roda no contêiner "spark": saúde do HDFS/YARN, fsck, teste de I/O no volume e teste Spark no YARN.
echo "=== versoes"; hadoop version | head -1; spark-submit --version 2>&1 | grep -m1 version; java -version 2>&1 | head -1; python3 --version
echo "=== HDFS"; hdfs dfsadmin -report | grep -E "Live datanodes|Configured Capacity|DFS Remaining:" | head -4
echo "=== YARN"; yarn node -list 2>/dev/null | tail -2
echo "=== I/O: volume nomeado (disco local), 2 GB com fsync/direct"
cd /data/landing
dd if=/dev/zero of=io.bin bs=4M count=512 conv=fdatasync 2>&1 | tail -1
dd if=io.bin of=/dev/null bs=4M iflag=direct 2>&1 | tail -1
echo "=== I/O: HDFS put/get de 2 GB"
s=$(date +%s.%N); hdfs dfs -put -f io.bin /tmp_io.bin; m=$(date +%s.%N); hdfs dfs -cat /tmp_io.bin >/dev/null; e=$(date +%s.%N)
python3 -c "print(f'put {2147.5/($m-$s):.0f} MB/s | leitura {2147.5/($e-$m):.0f} MB/s (a leitura pode usar cache)')"
echo "=== fsck"; hdfs fsck /tmp_io.bin -files -blocks | grep -E "Total blocks|Default replication|Average block replication|Missing blocks|Corrupt blocks|Status|is HEALTHY"
hdfs dfs -rm -skipTrash /tmp_io.bin >/dev/null; rm io.bin
echo "=== Spark no YARN"
cat > /tmp/smoke.py <<'PY'
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.appName("smoke").getOrCreate()
n = s.range(0, 20_000_000, numPartitions=16).groupBy((F.col("id") % 10).alias("k")).count().agg(F.sum("count")).first()[0]
print("RESULTADO", n, "executores:", s.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1)
s.stop()
PY
spark-submit /tmp/smoke.py 2>&1 | grep -E "RESULTADO|ERROR|Exception" | head -8
