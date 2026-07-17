[CmdletBinding()]
param(
    [switch]$SkipLocalValidation
)

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent

function Get-RequiredEnvironmentVariable([string]$Name) {
    $Value = [Environment]::GetEnvironmentVariable($Name)
    if ([string]::IsNullOrWhiteSpace($Value)) {
        throw "Required environment variable $Name is not set."
    }
    return $Value
}

$WorkspaceId = Get-RequiredEnvironmentVariable "FABRIC_WORKSPACE_ID"
$LakehouseId = Get-RequiredEnvironmentVariable "FABRIC_LAKEHOUSE_ID"
$ProviderRepo = Get-RequiredEnvironmentVariable "PROVIDER_REPO"
$Environment = if ($env:FABRIC_ENVIRONMENT) {
    $env:FABRIC_ENVIRONMENT
} else {
    "test"
}
$ConnId = if ($env:FABRIC_CONN_ID) {
    $env:FABRIC_CONN_ID
} else {
    "fabric_livy_e2e"
}
$Az = if ($env:AZURE_CLI_PATH) {
    $env:AZURE_CLI_PATH
} else {
    (Get-Command az -ErrorAction Stop).Source
}

$Drive = $Root.Substring(0, 1).ToLowerInvariant()
$WslRoot = "/mnt/$Drive" + $Root.Substring(2).Replace("\", "/")
$WslHome = (& wsl bash -lc 'printf %s "$HOME"').Trim()
if ($LASTEXITCODE -ne 0 -or -not $WslHome) {
    throw "Unable to determine the WSL home directory."
}
$AirflowVenv = if ($env:AIRFLOW_VENV) {
    $env:AIRFLOW_VENV
} else {
    "$WslHome/livy-e2e-venv"
}
$AirflowHome = if ($env:AIRFLOW_HOME) {
    $env:AIRFLOW_HOME
} else {
    "$WslHome/livy-e2e-airflow"
}

& (Join-Path $PSScriptRoot "build_jar.ps1")

& wsl env `
    "FABRIC_LIVY_E2E_ROOT=$WslRoot" `
    "PROVIDER_REPO=$ProviderRepo" `
    "AIRFLOW_VENV=$AirflowVenv" `
    "AIRFLOW_HOME=$AirflowHome" `
    bash "$WslRoot/scripts/setup_wsl.sh"
if ($LASTEXITCODE -ne 0) {
    throw "WSL setup failed."
}

if (-not $SkipLocalValidation) {
    & wsl env `
        "FABRIC_LIVY_E2E_ROOT=$WslRoot" `
        "AIRFLOW_VENV=$AirflowVenv" `
        "AIRFLOW_HOME=$AirflowHome" `
        "$AirflowVenv/bin/python" "$WslRoot/scripts/validate_local.py"
    if ($LASTEXITCODE -ne 0) {
        throw "Local validation failed."
    }
}

function Get-TokenPayload([string]$Resource) {
    $Raw = & $Az account get-access-token `
        --resource $Resource `
        --only-show-errors `
        --output json
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to mint token for $Resource"
    }
    return ($Raw | ConvertFrom-Json)
}

function Get-ExpiryEpoch($TokenPayload) {
    if ($TokenPayload.PSObject.Properties.Name -contains "expires_on") {
        return [int64]$TokenPayload.expires_on
    }
    return [DateTimeOffset]::Parse($TokenPayload.expiresOn).ToUnixTimeSeconds()
}

$FabricToken = Get-TokenPayload "https://api.fabric.microsoft.com"
$StorageToken = Get-TokenPayload "https://storage.azure.com"
$InputPayload = @{
    fabricAccessToken = $FabricToken.accessToken
    fabricExpiresAt = Get-ExpiryEpoch $FabricToken
    storageAccessToken = $StorageToken.accessToken
    storageExpiresAt = Get-ExpiryEpoch $StorageToken
    logicalDate = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
} | ConvertTo-Json -Compress

$InputPayload | & wsl env `
    "FABRIC_ENVIRONMENT=$Environment" `
    "FABRIC_WORKSPACE_ID=$WorkspaceId" `
    "FABRIC_LAKEHOUSE_ID=$LakehouseId" `
    "FABRIC_CONN_ID=$ConnId" `
    "FABRIC_LIVY_E2E_ROOT=$WslRoot" `
    "AIRFLOW_HOME=$AirflowHome" `
    "AIRFLOW_VENV=$AirflowVenv" `
    "$AirflowVenv/bin/python" "$WslRoot/scripts/run_airflow_with_token.py"
$ExitCode = $LASTEXITCODE

$FabricToken = $null
$StorageToken = $null
$InputPayload = $null

if ($ExitCode -ne 0) {
    throw "Live Airflow DAG test failed with exit code $ExitCode"
}
