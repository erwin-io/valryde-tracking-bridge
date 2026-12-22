<# Remove only the existing VALRYDE Tracking Bridge Windows service. Run elevated. #>
[CmdletBinding()]
param([string]$NssmExe)
$ErrorActionPreference = 'Stop'
$manager = Join-Path $PSScriptRoot 'Manage-BridgeService.ps1'
if ($NssmExe) { & $manager -Action Uninstall -NssmExe $NssmExe }
else { & $manager -Action Uninstall }
