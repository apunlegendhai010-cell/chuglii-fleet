$ErrorActionPreference = 'Continue'
$nodes = $env:NODES
$argsList = @('workflow','run','processor.yml','--repo',"$env:GITHUB_REPOSITORY",'--ref','main','-f','triggered_by=self-chain')
if (-not [string]::IsNullOrWhiteSpace($nodes)) { $argsList += @('-f', "nodes=$nodes") }
$ok = $false
for ($i = 1; $i -le 3; $i++) {
  & gh @argsList *> $null
  if ($LASTEXITCODE -eq 0) { $ok = $true; break }
  Start-Sleep -Seconds ($i * 10)
}
if (-not $ok) {
  Write-Host "  WARN: self-chain dispatch failed (node-watchman will re-dispatch)" -ForegroundColor Yellow
} else {
  Write-Host "  Next session queued (nodes=$nodes)" -ForegroundColor DarkGray
}
