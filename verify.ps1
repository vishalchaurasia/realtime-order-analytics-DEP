param([switch]$ConfirmLab)
# Compatibility entry point. Keep a single guarded recovery runner.
& "$PSScriptRoot\lab.ps1" -Experiment Recovery -ConfirmLab:$ConfirmLab
