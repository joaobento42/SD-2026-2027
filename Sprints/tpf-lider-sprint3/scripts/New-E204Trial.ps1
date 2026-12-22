[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^[A-Za-z0-9][A-Za-z0-9_-]{0,39}$')]
    [string]$Name,

    [string]$BaseDirectory = (Join-Path $env:LOCALAPPDATA 'SD-E204\trials')
)

$ErrorActionPreference = 'Stop'

if ([string]::IsNullOrWhiteSpace($BaseDirectory)) {
    throw 'BaseDirectory tem de apontar para uma pasta fora do repositorio.'
}

$repository = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\..\..'))
$repositoryPrefix = $repository.TrimEnd('\') + '\'
$base = [IO.Path]::GetFullPath($BaseDirectory)
$trial = [IO.Path]::GetFullPath((Join-Path $base $Name))

if ($trial.Equals($repository, [StringComparison]::OrdinalIgnoreCase) -or
    $trial.StartsWith($repositoryPrefix, [StringComparison]::OrdinalIgnoreCase)) {
    throw 'A pasta do ensaio tem de ficar fora do repositorio.'
}

if (Test-Path -LiteralPath $trial) {
    throw "A pasta do ensaio ja existe; nada foi alterado: $trial"
}

New-Item -ItemType Directory -Path $base -Force | Out-Null
New-Item -ItemType Directory -Path $trial | Out-Null

foreach ($directory in @('lider', 'recuperacao', 'replicas', 'evidencias', 'resultados')) {
    New-Item -ItemType Directory -Path (Join-Path $trial $directory) | Out-Null
}

Set-Content -LiteralPath (Join-Path $trial '.e204-trial') `
    -Value 'E2-04 isolated trial workspace' -Encoding Ascii

[PSCustomObject]@{
    TrialRoot = $trial
    LeaderWorkingDirectory = Join-Path $trial 'lider'
    RecoveryWorkingDirectory = Join-Path $trial 'recuperacao'
    ReplicaBaseDirectory = Join-Path $trial 'replicas'
    EvidenceDirectory = Join-Path $trial 'evidencias'
    ResultsDirectory = Join-Path $trial 'resultados'
}
