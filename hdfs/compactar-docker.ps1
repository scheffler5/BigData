# Compacta o disco virtual do Docker (docker_data.vhdx) e devolve o espaco livre ao Windows.
# Precisa ser executado como ADMINISTRADOR. Nenhum dado e apagado.
$vhdx = "$env:LOCALAPPDATA\Docker\wsl\disk\docker_data.vhdx"
$id = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
if (-not $id.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { Write-Host "ERRO: execute como Administrador." -ForegroundColor Red; exit 1 }
if (-not (Test-Path $vhdx)) { $vhdx = "C:\Users\Gabriel\AppData\Local\Docker\wsl\disk\docker_data.vhdx" }
if (-not (Test-Path $vhdx)) { Write-Host "ERRO: nao achei o docker_data.vhdx" -ForegroundColor Red; exit 1 }
function estado { "C: livre {0:N1} GB | docker_data.vhdx {1:N1} GB" -f ((Get-PSDrive C).Free/1GB), ((Get-Item $vhdx).Length/1GB) }
Write-Host "ANTES:  $(estado)"

Write-Host "1/4 Fechando o Docker Desktop (o portal-pi fica fora do ar por alguns minutos)..."
& "$env:ProgramFiles\Docker\Docker\resources\bin\docker.exe" desktop stop 2>&1 | Out-Null
Start-Sleep 15
Get-Process "Docker Desktop","com.docker.backend" -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
Write-Host "2/4 Desligando o WSL..."
wsl.exe --shutdown
Start-Sleep 10

Write-Host "3/4 Compactando (de 5 a 15 minutos, nao feche esta janela)..."
$dp = Join-Path $env:TEMP "compactar-docker.txt"
@("select vdisk file=`"$vhdx`"", "attach vdisk readonly", "compact vdisk", "detach vdisk", "exit") | Set-Content $dp -Encoding ascii
diskpart.exe /s $dp
Remove-Item $dp -ErrorAction SilentlyContinue
Write-Host "DEPOIS: $(estado)" -ForegroundColor Green

Write-Host "4/4 Reabrindo o Docker Desktop..."
Start-Process "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe"
Write-Host "Pronto. Aguarde ~1 minuto: o portal-pi volta sozinho. Pode fechar esta janela."
