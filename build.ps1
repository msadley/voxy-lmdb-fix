param(
    [switch]$RunTest
)

$ErrorActionPreference = 'Stop'

$Root = $PSScriptRoot
$JdkBin = 'C:\Users\Adley\AppData\Roaming\PrismLauncher\java\java-runtime-delta\bin'
$Javac = Join-Path $JdkBin 'javac.exe'
$Jar = Join-Path $JdkBin 'jar.exe'
$Java = Join-Path $JdkBin 'java.exe'

$PrismLibs = 'C:\Users\Adley\AppData\Roaming\PrismLauncher\libraries'
$VoxyJar = 'C:\Users\Adley\AppData\Roaming\PrismLauncher\instances\1.20.1-Client\minecraft\mods\voxy-0.2.13-alpha.jar'
$ProcessedMods = 'C:\Users\Adley\AppData\Roaming\PrismLauncher\instances\1.20.1-Client\minecraft\.fabric\processedMods'

$BuildDir = Join-Path $Root 'build'
$DepsDir = Join-Path $BuildDir 'deps'
$MainClasses = Join-Path $BuildDir 'classes\main'
$TestClasses = Join-Path $BuildDir 'classes\test'
$LibsDir = Join-Path $BuildDir 'libs'
$OutJar = Join-Path $LibsDir 'voxy-lmdb-fix-1.0.0.jar'

if (Test-Path $BuildDir) {
    Remove-Item -LiteralPath $BuildDir -Recurse -Force
}
New-Item -ItemType Directory -Force -Path $DepsDir, $MainClasses, $TestClasses, $LibsDir | Out-Null

# Extract lwjgl-lmdb-3.3.1.jar from voxy-0.2.13-alpha.jar for compilation
Add-Type -AssemblyName System.IO.Compression.FileSystem
$zip = [System.IO.Compression.ZipFile]::OpenRead($VoxyJar)
try {
    $lmdbEntry = $zip.GetEntry('META-INF/jars/lwjgl-lmdb-3.3.1.jar')
    if ($null -eq $lmdbEntry) {
        throw 'Could not find META-INF/jars/lwjgl-lmdb-3.3.1.jar inside voxy-0.2.13-alpha.jar'
    }
    $lmdbJar = Join-Path $DepsDir 'lwjgl-lmdb-3.3.1.jar'
    $fs = [System.IO.File]::OpenWrite($lmdbJar)
    try {
        $es = $lmdbEntry.Open()
        try {
            $es.CopyTo($fs)
        } finally {
            $es.Dispose()
        }
    } finally {
        $fs.Dispose()
    }
} finally {
    $zip.Dispose()
}

$LwjglCore = Join-Path $PrismLibs 'org\lwjgl\lwjgl\3.3.1\lwjgl-3.3.1.jar'
$FastUtil = Join-Path $PrismLibs 'it\unimi\dsi\fastutil\8.5.12\fastutil-8.5.12.jar'
$Mixin = Join-Path $PrismLibs 'net\fabricmc\sponge-mixin\0.17.5+mixin.0.8.7\sponge-mixin-0.17.5+mixin.0.8.7.jar'
$Slf4j = Join-Path $PrismLibs 'org\slf4j\slf4j-api\2.0.9\slf4j-api-2.0.9.jar'

foreach ($req in @($VoxyJar, $lmdbJar, $LwjglCore, $FastUtil, $Mixin, $Slf4j)) {
    if (-not (Test-Path -LiteralPath $req)) {
        throw "Missing required dependency: $req"
    }
}

$CompileCp = (@($VoxyJar, $lmdbJar, $LwjglCore, $FastUtil, $Mixin, $Slf4j) -join ';')

$MainSources = Get-ChildItem -Path (Join-Path $Root 'src\main\java') -Recurse -File -Filter '*.java' | ForEach-Object { $_.FullName }
Write-Host "Compiling $($MainSources.Count) main source files..."
& $Javac --release 17 -proc:none -Xlint:all -encoding UTF-8 -cp $CompileCp -d $MainClasses $MainSources
if ($LASTEXITCODE -ne 0) {
    throw "Main compilation failed with exit code $LASTEXITCODE"
}

Copy-Item -Path (Join-Path $Root 'src\main\resources\*') -Destination $MainClasses -Recurse -Force

Write-Host "Packaging $OutJar..."
& $Jar --create --file $OutJar -C $MainClasses .
if ($LASTEXITCODE -ne 0) {
    throw "Packaging failed with exit code $LASTEXITCODE"
}
Write-Host "Built $OutJar"

if ($RunTest) {
    $TestSources = Get-ChildItem -Path (Join-Path $Root 'src\test\java') -Recurse -File -Filter '*.java' | ForEach-Object { $_.FullName }
    $TestCp = "$OutJar;$CompileCp"
    Write-Host "Compiling smoke test..."
    & $Javac --release 17 -proc:none -encoding UTF-8 -cp $TestCp -d $TestClasses $TestSources
    if ($LASTEXITCODE -ne 0) {
        throw "Test compilation failed with exit code $LASTEXITCODE"
    }

    $NativeJars = Get-ChildItem -Path $ProcessedMods -File -Filter '*lwjgl*.jar' |
        Where-Object { $_.Name -match 'lwjgl_natives-windows|lwjgl-lmdb_natives-windows' } |
        ForEach-Object { $_.FullName }
    $RunCp = (@($TestClasses, $OutJar, $VoxyJar, $lmdbJar, $LwjglCore, $FastUtil, $Slf4j) + $NativeJars) -join ';'
    Write-Host "Running FixedLMDBSmokeTest with native Windows LMDB..."
    & $Java -cp $RunCp com.msadley.voxylmdbfix.FixedLMDBSmokeTest
    if ($LASTEXITCODE -ne 0) {
        throw "Smoke test failed with exit code $LASTEXITCODE"
    }
}
