$ErrorActionPreference = 'Stop'
function Invoke-FixtureCompose {
    docker compose --env-file NUL -p ordersv2 -f compose.yaml @args
    if ($LASTEXITCODE -ne 0) { throw "Fixture command failed" }
}
Invoke-FixtureCompose stop producer consumer dashboard analytics
Invoke-FixtureCompose up -d --wait postgres kafka
Invoke-FixtureCompose build consumer
$submit = "spark-submit --master local[1] --driver-memory 512m --conf spark.ui.enabled=false verify_v2.py"
Invoke-FixtureCompose run --rm --no-deps -T consumer sh -ec "$submit && $submit resume"
