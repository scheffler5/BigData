# uma linha de estado: espaço livre, memória, último trecho de um log no contêiner (arg via variável LOGFILE)
$livre = (Get-PSDrive C).Free/1GB; $ram = (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1MB
$l = cmd /c "`"$DOCKER_EXE`" compose exec -T spark bash -c `"tail -c 400 $LOGFILE | tr '\r' '\n' | grep -v '^\s*$' | tail -1 | cut -c1-150`"" 2>&1
"C: livre {0:N1} GB | RAM livre {1:N1} GB | {2}" -f $livre,$ram,($l -join ' ')
