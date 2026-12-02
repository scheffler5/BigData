# Se o motor estiver desligado, abre o Docker Desktop na sessão gráfica logada (tarefa temporária, apagada em seguida)
docker info --format '{{.ServerVersion}}' *> $null
if($LASTEXITCODE -ne 0){
  $a = New-ScheduledTaskAction -Execute "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe"
  $p = New-ScheduledTaskPrincipal -UserId ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive
  $s = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero)
  try {
    Register-ScheduledTask -TaskName "tmp-abrir-docker-cnpj" -Action $a -Principal $p -Settings $s -Force -ErrorAction Stop | Out-Null
    Start-ScheduledTask -TaskName "tmp-abrir-docker-cnpj" -ErrorAction Stop
    foreach($i in 1..36){ Start-Sleep 5; docker info --format '{{.ServerVersion}}' *> $null; if($LASTEXITCODE -eq 0){break} }
  } finally { Unregister-ScheduledTask -TaskName "tmp-abrir-docker-cnpj" -Confirm:$false -ErrorAction SilentlyContinue }
  docker info --format '{{.ServerVersion}}' *> $null
  if($LASTEXITCODE -ne 0){ "ERRO: Docker nao ligou. Confirme que o Windows do servidor esta com a sessao do usuario aberta."; exit 1 }
}
