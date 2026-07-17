[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent
$Source = Join-Path $Root "apps\java\src\com\microsoft\fabric\e2e\FabricLivyJarApp.java"
$Classes = Join-Path $Root "build\classes"
$JarPath = Join-Path $Root "dist\fabric-livy-e2e.jar"
$MainClass = "com.microsoft.fabric.e2e.FabricLivyJarApp"

if (Test-Path $Classes) {
    Remove-Item $Classes -Recurse -Force
}
New-Item -ItemType Directory -Force -Path $Classes | Out-Null
New-Item -ItemType Directory -Force -Path (Split-Path $JarPath -Parent) | Out-Null

& javac --release 11 -d $Classes $Source
if ($LASTEXITCODE -ne 0) {
    throw "javac failed with exit code $LASTEXITCODE"
}

& jar --create --file $JarPath --main-class $MainClass -C $Classes .
if ($LASTEXITCODE -ne 0) {
    throw "jar failed with exit code $LASTEXITCODE"
}

$MajorLine = & javap -verbose -classpath $JarPath $MainClass |
    Select-String -Pattern "major version:" |
    Select-Object -First 1
if (-not $MajorLine -or $MajorLine.Line -notmatch "major version:\s+55") {
    throw "Expected Java 11 class-file major version 55; got: $MajorLine"
}

Write-Host "Built $JarPath (Java class-file major version 55)."
