[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$TrialRoot
)

$ErrorActionPreference = 'Stop'

$trial = [IO.Path]::GetFullPath($TrialRoot)
$marker = Join-Path $trial '.e204-trial'
if (-not (Test-Path -LiteralPath $marker -PathType Leaf)) {
    throw "Nao encontrei o marcador de ensaio isolado: $trial"
}

$source = Join-Path $trial 'lider\dados-lider'
$requiredFiles = @('master.key', 'replicas.txt')
foreach ($name in $requiredFiles) {
    $path = Join-Path $source $name
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        throw "Ficheiro necessario em falta no lider isolado: $path"
    }
}

$recovery = Join-Path $trial 'recuperacao\dados-lider'
if (Test-Path -LiteralPath $recovery) {
    throw "A pasta de recuperacao ja existe; nada foi alterado: $recovery"
}

New-Item -ItemType Directory -Path $recovery | Out-Null
foreach ($name in $requiredFiles) {
    Copy-Item -LiteralPath (Join-Path $source $name) -Destination $recovery
}

$copiedFiles = @(Get-ChildItem -LiteralPath $recovery -File | Select-Object -ExpandProperty Name | Sort-Object)
if (($copiedFiles -join ',') -ne 'master.key,replicas.txt') {
    throw "A pasta de recuperacao nao contem exatamente master.key e replicas.txt: $recovery"
}

foreach ($name in $requiredFiles) {
    $sourceHash = (Get-FileHash -LiteralPath (Join-Path $source $name) -Algorithm SHA256).Hash
    $copyHash = (Get-FileHash -LiteralPath (Join-Path $recovery $name) -Algorithm SHA256).Hash
    if ($sourceHash -ne $copyHash) {
        throw "A copia de $name nao corresponde ao original isolado."
    }
}

[PSCustomObject]@{
    RecoveryWorkingDirectory = Join-Path $trial 'recuperacao'
    RecoveryDataDirectory = $recovery
    PreservedFiles = $copiedFiles
    SourceDataPreserved = $true
}
