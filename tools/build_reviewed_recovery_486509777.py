from pathlib import Path
root=Path(__file__).resolve().parents[1]
source=(root/'website-downloads/nairapips-dd-isolated-audit.ps1').read_text()
source=source.replace("param([string]$Login='486394417',[ValidateRange(1,4)][int]$Shard=1)","param([string]$Login='486509777',[ValidateRange(1,4)][int]$Shard=3,[switch]$Apply)\nif (-not $Apply -or $Login -ne '486509777') { throw 'This owner-reviewed recovery is restricted to MT5 486509777 and requires -Apply.' }")
source=source.replace("Write-Host 'Read-only report complete. The separate diagnostic terminal has been closed.'\nWrite-Host 'Production monitoring and journals were left running and unchanged.'",'')
helper=(root/'reviewed_journal_486509777.py').read_text()
helper+='''\nif __name__=='__main__':
    import sys
    sys.path.insert(0,str(Path(sys.argv[1]).parent))
    try:print(json.dumps(install_missing(*sys.argv[1:]),indent=2),flush=True)
    except Exception as exc:
        print('Reviewed recovery not completed: '+(str(exc) if isinstance(exc,ValueError) else type(exc).__name__),flush=True)
        sys.exit(1)
'''
source+="\n$recoveryCode=@'\n"+helper+"'@\n"
source+='''$recoveryScript=Join-Path $auditRoot 'reviewed_recover.py'
[IO.File]::WriteAllText($recoveryScript,$recoveryCode,(New-Object Text.UTF8Encoding($false)))
& $worker.ExecutablePath $recoveryScript $paths[0] 'C:\\NairaPips_DD_Fleet\\state\\monitorable_accounts_snapshot.json' $output
if ($LASTEXITCODE -ne 0) { throw 'Journal recovery was not confirmed. Send the visible result; do not delete any state.' }
Write-Host 'Reviewed missing journal created for MT5 486509777 only. Existing workers remain running.'
Write-Host 'Past floating-equity gap remains flagged for review. No trading commands were sent by this script.'
'''
(root/'website-downloads/nairapips-dd-reviewed-recovery-486509777.ps1').write_text(source)
