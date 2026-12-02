docker compose up -d namenode datanode resourcemanager nodemanager spark 2>&1 | Out-String
Start-Sleep 40
docker compose ps --format "table {{.Service}}\t{{.State}}\t{{.Status}}" 2>&1 | Out-String
docker compose cp docker/init_hdfs.sh spark:/tmp/init_hdfs.sh 2>&1 | Out-Null
docker compose exec -T spark bash /tmp/init_hdfs.sh 2>&1 | Out-String
