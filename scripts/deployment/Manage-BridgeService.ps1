<#
.SYNOPSIS
Manage the durable VALRYDE Bridge Windows service from this existing checkout.
.EXAMPLE
.\scripts\deployment\Manage-BridgeService.ps1 -Action Validate
.EXAMPLE
.\scripts\deployment\Manage-BridgeService.ps1 -Action Install -NssmExe C:\Tools\nssm\nssm.exe
.EXAMPLE
.\scripts\deployment\Manage-BridgeService.ps1 -Action Update -NssmExe C:\Tools\nssm\nssm.exe
.DESCRIPTION
Run Install/Start/Restart/Update/Deploy/Uninstall elevated. A trusted NSSM binary and Node 24 must
already exist. This script never downloads service software or copies the repo.
Populate the ignored .env first unless uninstalling. Deploy removes and recreates the service registration after code validation. Update fetches only main and fast-forwards;
-Revision can pin a fully reviewed main SHA. The Windows NetworkService identity needs
read/execute access to Node, the checkout and .env, but not write access.
The worker writes to the VALRYDE DB; test on the isolated development target first.
#>
[CmdletBinding()]
param(
    [ValidateSet('Validate','Install','Start','Restart','Update','Deploy','Uninstall','Status')]
    [string] $Action = 'Status',
    [string] $NssmExe,
    [string] $NodeExe,
    [ValidatePattern('^[a-fA-F0-9]{40}$')]
    [string] $Revision
)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$serviceName = 'valryde-tracking-bridge'
$checkout = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path

function Invoke-Checked {
    param([Parameter(Mandatory)][string] $Program,[Parameter(Mandatory)][string[]] $Arguments)
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Command failed (exit $LASTEXITCODE): $Program" }
}
function Assert-Clean {
    $dirty = @(Invoke-Checked git @('status','--porcelain','--untracked-files=no'))
    if ($dirty.Count -gt 0) { throw 'Checkout has tracked local changes; no update performed.' }
}
function Get-BridgePort {
    # Read only the actual ignored .env and use the Bridge config contract.
    # Pipe ASCII code rather than passing credentials on the command line.
    $preflight = @'
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseEnv } from 'node:util';
try {
  const root = resolve(process.argv[2]);
  const env = parseEnv(readFileSync(resolve(root, '.env'), 'utf8'));
  if (env.BRIDGE_ADAPTIVE_TEST_ONLY === 'yes') throw Error('test mode');
  const { loadBridgeConfig } = await import(pathToFileURL(resolve(root, 'src/tracking/bridge-config.js')).href);
  const config = loadBridgeConfig(env);
  if (!config.healthPort) throw Error('health disabled');
  const db = new URL(config.persistence.databaseUrl);
  const local = ['localhost', '127.0.0.1', '[::1]'].includes(db.hostname);
  if (db.pathname.toLowerCase().includes('traccar')) throw Error('wrong database');
  if (!local && (!config.persistence.databaseSsl ||
      ['disable','allow','prefer','no-verify'].includes(db.searchParams.get('sslmode')))) throw Error('remote database TLS required');
  if (env.BRIDGE_REDIS_URL) {
    const cache = new URL(env.BRIDGE_REDIS_URL);
    if (cache.protocol !== 'rediss:' && !(cache.protocol === 'redis:' &&
        ['localhost','127.0.0.1','[::1]'].includes(cache.hostname))) throw Error('remote Redis TLS required');
  }
  if (process.argv[3] === 'probe') {
    const credentials = Buffer.from(config.traccar.email + ':' + config.traccar.password).toString('base64');
    const response = await fetch(config.traccar.baseUrl + '/api/devices', {
      headers: { authorization: 'Basic ' + credentials, accept: 'application/json' },
      redirect: 'error', signal: AbortSignal.timeout(config.traccar.timeoutMs),
    });
    if (!response.ok) throw Error('Traccar authenticated read unavailable');
    await response.body?.cancel();
  }
  console.log(config.healthPort);
} catch {
  console.error('Bridge preflight failed. Verify ignored .env, Traccar credentials, application DB, TLS and enabled health.');
  process.exitCode = 1;
}
'@
    $probeMode = if ($Action -eq 'Validate') { 'offline' } else { 'probe' }
    $portText = @($preflight | & $NodeExe --input-type=module - $checkout $probeMode)
    if ($LASTEXITCODE -ne 0) { throw 'Bridge preflight failed before service start.' }
    if ($portText.Count -ne 1 -or $portText[0] -notmatch '^\d{1,5}$') { throw 'Invalid preflight result.' }
    return [int]$portText[0]
}
function Wait-BridgeHealth {
    for ($attempt = 0; $attempt -lt 60; $attempt++) {
        try {
            $body = Invoke-RestMethod -Uri "http://127.0.0.1:$script:healthPort/health" -TimeoutSec 3 -ErrorAction Stop
            if ($body.mode -eq 'durable' -and $body.state -eq 'RUNNING' -and $body.persistence.leaseHeld -eq $true) {
                Write-Host 'Bridge ready: durable RUNNING state and writer lease held.'
                return
            }
        } catch { }
        Start-Sleep -Seconds 2
    }
    throw 'Bridge health did not become ready; inspect the service log without exposing credentials.'
}
function Assert-ServiceConfiguration {
    param([switch]$WithoutNode)
    $service = Get-CimInstance Win32_Service -Filter "Name='$serviceName'" -ErrorAction Stop
    if ($null -eq $service -or $service.PathName.Trim('"') -ne $NssmExe) {
        throw 'Existing service is not managed by the supplied NSSM executable; refusing to overwrite it.'
    }
    $application = @(Invoke-Checked $NssmExe @('get',$serviceName,'Application'))
    $directory = @(Invoke-Checked $NssmExe @('get',$serviceName,'AppDirectory'))
    $arguments = @(Invoke-Checked $NssmExe @('get',$serviceName,'AppParameters'))
    if ($application.Count -ne 1 -or (-not $WithoutNode -and $application[0] -ne $NodeExe) -or
        ($WithoutNode -and [IO.Path]::GetFileName($application[0]) -ne 'node.exe') -or
        $directory.Count -ne 1 -or $directory[0] -ne $checkout -or
        $arguments.Count -ne 1 -or $arguments[0] -ne 'src/bridge.js') {
        throw 'Existing service does not use this exact checkout/Node executable; refusing to overwrite it.'
    }
}
function Stop-Bridge {
    $service = Get-Service -Name $serviceName -ErrorAction Stop
    if ($service.Status -ne 'Stopped') {
        Stop-Service -Name $serviceName -ErrorAction Stop
        $service.WaitForStatus('Stopped',[TimeSpan]::FromSeconds(140))
    }
}
function Remove-BridgeService {
    Assert-ServiceConfiguration -WithoutNode
    Stop-Bridge
    Invoke-Checked $NssmExe @('remove',$serviceName,'confirm')
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        if (-not (Get-Service -Name $serviceName -ErrorAction SilentlyContinue)) {
            Write-Host 'Bridge Windows service removed. Checkout, .env, logs and databases preserved.'
            return
        }
        Start-Sleep -Seconds 1
    }
    throw 'Windows still reports the service registration. Close Services MMC or wait for service handles to close before reinstalling.'
}
function Register-BridgeService {
    $dedicatedRoot = Join-Path $env:ProgramData 'VALRYDE'
    $dedicatedWrapper = Join-Path $dedicatedRoot 'tools\nssm\nssm.exe'
    if ($NssmExe -eq $dedicatedWrapper) {
        foreach ($path in @($dedicatedRoot,(Join-Path $dedicatedRoot 'tools'),(Split-Path $NssmExe),$NssmExe)) {
            Invoke-Checked icacls @($path,'/grant','*S-1-5-20:(RX)')
        }
    }
    Invoke-Checked icacls @((Join-Path $checkout '.env'),'/grant','*S-1-5-20:R')
    Invoke-Checked $NssmExe @('install',$serviceName,$NodeExe)
    Invoke-Checked $NssmExe @('set',$serviceName,'Start','SERVICE_DEMAND_START')
    Invoke-Checked $NssmExe @('set',$serviceName,'AppDirectory',$checkout)
    Invoke-Checked $NssmExe @('set',$serviceName,'AppParameters','src/bridge.js')
    Invoke-Checked $NssmExe @('set',$serviceName,'ObjectName','NT AUTHORITY\NetworkService')
    Invoke-Checked $NssmExe @('set',$serviceName,'AppStopMethodConsole','120000')
    Invoke-Checked $NssmExe @('set',$serviceName,'AppStopMethodSkip','6')
    Invoke-Checked $NssmExe @('set',$serviceName,'AppExit','Default','Restart')
    $logDirectory = Join-Path $checkout 'logs'
    [void](New-Item -ItemType Directory -Path $logDirectory -Force)
    Invoke-Checked icacls @($logDirectory,'/grant','*S-1-5-20:(OI)(CI)M')
    Invoke-Checked $NssmExe @('set',$serviceName,'AppStdout',(Join-Path $logDirectory 'bridge.stdout.log'))
    Invoke-Checked $NssmExe @('set',$serviceName,'AppStderr',(Join-Path $logDirectory 'bridge.stderr.log'))
    Invoke-Checked $NssmExe @('set',$serviceName,'AppRotateFiles','1')
    Invoke-Checked $NssmExe @('set',$serviceName,'AppRotateOnline','1')
    Invoke-Checked $NssmExe @('set',$serviceName,'AppRotateBytes','10485760')
}
function Start-Bridge {
    Start-Service -Name $serviceName -ErrorAction Stop
    Wait-BridgeHealth
}
function Install-Dependencies {
    Invoke-Checked npm.cmd @('ci','--no-audit','--no-fund')
    # Never let service deployment tests target the owner's development DB.
    $lastTestDb = [Environment]::GetEnvironmentVariable('TEST_DATABASE_URL','Process')
    $lastTestRedis = [Environment]::GetEnvironmentVariable('TEST_REDIS_URL','Process')
    try {
        Remove-Item Env:TEST_DATABASE_URL,Env:TEST_REDIS_URL -ErrorAction SilentlyContinue
        Invoke-Checked npm.cmd @('test')
    } finally {
        if ($null -eq $lastTestDb) { Remove-Item Env:TEST_DATABASE_URL -ErrorAction SilentlyContinue } else { $env:TEST_DATABASE_URL = $lastTestDb }
        if ($null -eq $lastTestRedis) { Remove-Item Env:TEST_REDIS_URL -ErrorAction SilentlyContinue } else { $env:TEST_REDIS_URL = $lastTestRedis }
    }
}

Push-Location $checkout
try {
    if (-not (Test-Path '.git') -or -not (Test-Path 'src/bridge.js')) { throw 'Run from the original Bridge repository.' }
    if ($Action -eq 'Status') { Get-Service -Name $serviceName -ErrorAction Stop; return }
    if ((Invoke-Checked git @('branch','--show-current')) -ne 'main') { throw 'Switch to main first.' }
    if ($Action -eq 'Uninstall') {
        $principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
        if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run the service operation elevated.' }
        if (-not (Get-Service -Name $serviceName -ErrorAction SilentlyContinue)) { Write-Host 'Bridge service is not installed.'; return }
        if (-not $NssmExe) {
            $installedWrapper = Join-Path $env:ProgramData 'VALRYDE\tools\nssm\nssm.exe'
            if (Test-Path -LiteralPath $installedWrapper -PathType Leaf) { $NssmExe = $installedWrapper }
            else { $NssmExe = (Get-Command nssm.exe -ErrorAction Stop).Source }
        }
        $NssmExe = (Resolve-Path -LiteralPath $NssmExe).Path
        Remove-BridgeService
        return
    }
    if (-not $NodeExe) { $NodeExe = (Get-Command node -ErrorAction Stop).Source }
    $NodeExe = (Resolve-Path -LiteralPath $NodeExe).Path
    if ((Invoke-Checked $NodeExe @('-p','process.versions.node.split(".")[0]')) -ne '24') { throw 'Use Node 24.' }
    Invoke-Checked git @('check-ignore','--quiet','--','.env')
    $script:healthPort = Get-BridgePort
    if ($Action -eq 'Validate') { Write-Host "Preflight passed, loopback health port $script:healthPort"; return }
    $principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
    if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run the service operation elevated.' }
    if (-not $NssmExe) {
        $installedWrapper = Join-Path $env:ProgramData 'VALRYDE\tools\nssm\nssm.exe'
        if (Test-Path -LiteralPath $installedWrapper -PathType Leaf) { $NssmExe = $installedWrapper }
        else { $NssmExe = (Get-Command nssm.exe -ErrorAction Stop).Source }
    }
    $NssmExe = (Resolve-Path -LiteralPath $NssmExe).Path
    if ($Action -eq 'Install') {
        if (Get-Service -Name $serviceName -ErrorAction SilentlyContinue) {
            Assert-ServiceConfiguration
        } else {
            Assert-Clean
            Install-Dependencies
            Register-BridgeService
        }
        Start-Bridge
        Set-Service -Name $serviceName -StartupType Automatic
        return
    }
    $hasService = [bool](Get-Service -Name $serviceName -ErrorAction SilentlyContinue)
    if ($hasService) { Assert-ServiceConfiguration }
    elseif ($Action -ne 'Deploy') { throw 'Bridge service is not installed. Use Install or Deploy.' }
    if ($Action -eq 'Start') { Start-Bridge; return }
    if ($Action -eq 'Restart') { Stop-Bridge; Start-Bridge; return }
    if ($Action -in @('Update','Deploy')) {
        Assert-Clean
        Invoke-Checked git @('fetch','origin','main')
        if (-not $Revision) { $Revision = Invoke-Checked git @('rev-parse','origin/main') }
        Write-Host "Updating to fetched main commit $Revision"
        Invoke-Checked git @('merge-base','--is-ancestor',$Revision,'origin/main')
        $old = Invoke-Checked git @('rev-parse','HEAD')
        Invoke-Checked git @('merge-base','--is-ancestor',$old,$Revision)
        if ((Invoke-Checked git @('branch','--show-current')) -ne 'main') { throw 'Switch to clean main first.' }
        if ($hasService) { Stop-Bridge }
        try {
            Invoke-Checked git @('merge','--ff-only',$Revision)
            Install-Dependencies
            $script:healthPort = Get-BridgePort
            if ($Action -eq 'Deploy') {
                if ($hasService) { Remove-BridgeService }
                Register-BridgeService
            }
            Start-Bridge
            Set-Service -Name $serviceName -StartupType Automatic
            Write-Host "Bridge ready at $(Invoke-Checked git @('rev-parse','HEAD'))"
        } catch {
            if (Get-Service -Name $serviceName -ErrorAction SilentlyContinue) { Assert-ServiceConfiguration; Stop-Bridge }
            Assert-Clean
            # Rewind only our own fast-forward, in the clean original main checkout.
            if ((Invoke-Checked git @('branch','--show-current')) -ne 'main') { throw 'Unexpected branch; manual rollback required.' }
            if ((Invoke-Checked git @('rev-parse','HEAD')) -notin @($old,$Revision)) { throw 'Unexpected commit; manual rollback required.' }
            Invoke-Checked git @('reset','--keep',$old)
            Install-Dependencies
            $script:healthPort = Get-BridgePort
            if ($hasService) {
                if (-not (Get-Service -Name $serviceName -ErrorAction SilentlyContinue)) { Register-BridgeService }
                Start-Bridge
                Set-Service -Name $serviceName -StartupType Automatic
            } elseif (Get-Service -Name $serviceName -ErrorAction SilentlyContinue) { Remove-BridgeService }
            throw 'Update failed; previous version restored on local main. Inspect before updating; never force-push this rollback.'
        }
    }
} finally { Pop-Location }
