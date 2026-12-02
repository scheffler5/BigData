# no servidor: move os ZIPs enviados para o volume do Docker, e o IBGE para o HDFS; depois inicia a ingestão Bronze em segundo plano
$z = Get-ChildItem "$env:USERPROFILE\cnpj-bigdata\zips\*.zip"
"zips a mover: $($z.Count)"
cmd /c "`"$DOCKER_EXE`" compose exec -T spark mkdir -p /data/landing/zips /tmp/ibge /home/hadoop/warehouse"
foreach($f in $z){ cmd /c "`"$DOCKER_EXE`" compose cp `"$($f.FullName)`" spark:/data/landing/zips/$($f.Name) >nul 2>&1"; if($LASTEXITCODE -eq 0){ Remove-Item $f.FullName } else { "FALHA ao copiar $($f.Name)" } }
cmd /c "`"$DOCKER_EXE`" compose cp ibge/. spark:/tmp/ibge >nul 2>&1"
cmd /c "`"$DOCKER_EXE`" compose cp warehouse/. spark:/home/hadoop/warehouse >nul 2>&1"
cmd /c "`"$DOCKER_EXE`" compose cp spark/. spark:/home/hadoop/spark >nul 2>&1"
cmd /c "`"$DOCKER_EXE`" compose exec -T spark bash -c `"hdfs dfsadmin -safemode wait; for t in municipios populacao; do hdfs dfs -mkdir -p /datalake/bronze/ibge/`$t && hdfs dfs -put -f /tmp/ibge/`$t.parquet /datalake/bronze/ibge/`$t/; done; hdfs dfs -ls -R /datalake/bronze/ibge | grep parquet`""
cmd /c "`"$DOCKER_EXE`" compose exec -T -d spark bash -c `"cd /home/hadoop/spark && nohup python3 coleta_hdfs.py --competencia 2026-10 > /data/landing/coleta.log 2>&1`""
"ingestao iniciada"
