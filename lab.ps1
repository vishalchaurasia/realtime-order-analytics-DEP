param([Parameter(Mandatory=$true)][ValidateSet('Recovery','Analytics','Benchmark')][string]$Experiment,
      [switch]$ConfirmLab)
$ErrorActionPreference='Stop'
if (!$ConfirmLab) { throw 'Review docs/EVIDENCE.md and pass -ConfirmLab for an isolated experiment.' }
$ram=[math]::Floor((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)
$disk=[math]::Round((Get-PSDrive -Name (Get-Location).Drive.Name).Free/1GB,2)
Write-Output "Host available: $ram MiB RAM, $disk GiB disk"
if ($ram -lt 512 -or $disk -lt 5) { throw 'Insufficient host headroom' }
$service=if ($Experiment -eq 'Analytics') {'analytics'} else {'consumer'}
docker compose --env-file NUL -p ordersv2 -f compose.yaml run --rm --no-deps -T -e "HOST_FREE_MIB=$ram" -e "HOST_FREE_GIB=$disk" $service python -u lab.py $Experiment --confirmed
if ($LASTEXITCODE -ne 0) { throw 'Lab execution did not pass' }
