# Cabeçalho para comandos Docker por SSH: configuração própria e vazia (sem cofre de credenciais do Windows)
$env:DOCKER_CONFIG="$env:USERPROFILE\cnpj-bigdata\.dockercfg"
New-Item -ItemType Directory -Force $env:DOCKER_CONFIG | Out-Null
if(!(Test-Path "$env:DOCKER_CONFIG\config.json")){ [IO.File]::WriteAllText("$env:DOCKER_CONFIG\config.json",'{}') }
$env:DOCKER_HOST="npipe:////./pipe/dockerDesktopLinuxEngine"
cd "$env:USERPROFILE\cnpj-bigdata"
# o CLI detecta docker-credential-*.exe pelo PATH: remove a pasta do PATH desta sessão e chama o docker pelo caminho completo
$global:DOCKER_EXE=(Get-Command docker.exe).Source
$env:PATH=(($env:PATH -split ';') | Where-Object { $_ -and !(Test-Path (Join-Path $_ 'docker-credential-desktop.exe')) -and !(Test-Path (Join-Path $_ 'docker-credential-wincred.exe')) }) -join ';'
Set-Alias -Name docker -Value $global:DOCKER_EXE -Scope Global
