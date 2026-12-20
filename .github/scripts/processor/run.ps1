$maxRestarts = 5
$restartCount = 0
$sessionStart = Get-Date
# Stop retrying crashes in the last 10 min of the 330m session so tear-down stays clean.
$sessionDeadline = $sessionStart.AddMinutes(320)

while ($true) {
  & .\chaturbate-dvr.exe --processor-mode --no-tunnel
  $code = $LASTEXITCODE
  echo "PROCESSOR_EXIT_CODE=$code" >> $env:GITHUB_ENV
  Write-Host ""
  $col = if ($code -eq 0) { 'Green' } else { 'Yellow' }
  Write-Host "  Processor exited with code $code" -ForegroundColor $col
  if ($code -eq 0 -or $restartCount -ge $maxRestarts -or (Get-Date) -ge $sessionDeadline) {
    break
  }
  $restartCount++
  Write-Host "  Restarting crashed shard in 30s ($restartCount/$maxRestarts)..." -ForegroundColor Yellow
  Start-Sleep -Seconds 30
}
exit 0
