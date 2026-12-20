$ErrorActionPreference = 'Stop'
$now = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$start = 0
if ($env:START_TIME) { [void][int64]::TryParse($env:START_TIME, [ref]$start) }
$dur = if ($start -gt 0) { [math]::Max(0, $now - $start) } else { 0 }
$h = [math]::Floor($dur / 3600)
$m = [math]::Floor(($dur % 3600) / 60)
$s = $dur % 60
$code = if ($env:PROCESSOR_EXIT_CODE) { $env:PROCESSOR_EXIT_CODE } else { 'n/a' }
$sha = if ($env:GITHUB_SHA) { $env:GITHUB_SHA.Substring(0, 7) } else { 'unknown' }
$node = if ($env:NODE_ID) { $env:NODE_ID } else { 'processor' }
$trigger = if ($env:TRIGGERED_BY) { $env:TRIGGERED_BY } else { 'manual' }
$md = @(
  '### Processor session summary',
  '',
  '| Field | Value |',
  '|---|---|',
  ("| Node | ``{0}`` |" -f $node),
  ("| Trigger | ``{0}`` |" -f $trigger),
  ("| Commit | ``{0}`` |" -f $sha),
  ("| Started (UTC) | {0} |" -f $env:START_UTC),
  ("| Duration | {0}h {1}m {2}s |" -f $h, $m, $s),
  ("| Exit code | ``{0}`` |" -f $code)
) -join "`n"
Add-Content -Path $env:GITHUB_STEP_SUMMARY -Value $md
Write-Host "  Session report written to the job summary." -ForegroundColor Cyan
