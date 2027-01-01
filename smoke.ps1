$ErrorActionPreference = 'Stop'
function Invoke-OrderCompose {
    docker compose --env-file NUL -p ordersv2 -f compose.yaml @args
    if ($LASTEXITCODE -ne 0) { throw "Compose check failed" }
}
function Get-OrderCount {
    [long](Invoke-OrderCompose exec -T postgres psql -U pipeline -d order_analytics -Atc 'SELECT count(*) FROM raw.orders')
}
$initial = Get-OrderCount
$deadline = (Get-Date).AddMinutes(4)
do {
    Start-Sleep -Seconds 10
    $current = Get-OrderCount
    $commits = Invoke-OrderCompose exec -T consumer find /state -type f -path '*/raw_orders/commits/*'
    $ready = ($current -gt $initial) -and ($commits -match '/commits/[0-9]+$')
} until ($ready -or (Get-Date) -gt $deadline)
if ($current -le $initial) { throw 'No new committed rows within four minutes' }
if (!$ready) { throw "Missing checkpoint commits" }

if ((Invoke-RestMethod http://127.0.0.1:8501/_stcore/health) -ne 'ok') { throw 'Streamlit unavailable' }
@"
from streamlit.testing.v1 import AppTest
app = AppTest.from_file('dashboard.py').run(timeout=45)
assert not app.exception and not app.error
values = {m.label: m.value for m in app.metric}
print(values)
assert values['Kafka metadata'] == 'Topic found'
assert int(values['Processed records'].replace(',', '')) >= $current
assert int(values['Distinct orders'].replace(',', '')) > 0
"@ | docker compose --env-file NUL -p ordersv2 -f compose.yaml exec -T dashboard python -
if ($LASTEXITCODE -ne 0) { throw 'Dashboard check failed' }
Write-Output "Committed rows grew from $initial to $current"
