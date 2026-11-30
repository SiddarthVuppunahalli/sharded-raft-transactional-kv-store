# Run from the repository root after reviewing the changes.
$ErrorActionPreference = 'Stop'
function Invoke-Git {
    param([Parameter(ValueFromRemainingArguments = $true)][string[]]$Arguments)
    & git @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Git operation failed: $Arguments" }
}
$branch = & git branch --show-current
if ($LASTEXITCODE -ne 0 -or $branch -ne 'siddarth/distributed-transactions') {
    throw 'Switch to siddarth/distributed-transactions before committing.'
}
& git diff --cached --quiet
if ($LASTEXITCODE -ne 0) { throw 'Existing staged changes found. Review or unstage them first.' }
Invoke-Git add -- docs/transactions-plan.md
Invoke-Git commit -m 'docs(txn): track implementation stages and correctness gates'
Invoke-Git add -- 2-SharingAndMetadata/backend/cmd/metadata.py 2-SharingAndMetadata/backend/sharing/metadata.py 2-SharingAndMetadata/backend/sharing/raft.py 2-SharingAndMetadata/tests/test_transaction_journal.py 2-SharingAndMetadata/tests/test_transaction_raft.py
Invoke-Git commit -m 'feat(metadata): replicate immutable transaction decisions and recovery acknowledgments'
Invoke-Git add -- transactions docs/transaction-protocol.md
Invoke-Git commit -m 'feat(txn): add MVCC state machine and coordinator protocol foundation'
Invoke-Git add -- multiraft/transaction_storage.go multiraft/transaction_storage_test.go
Invoke-Git commit -m 'feat(storage): atomically checkpoint participant MVCC state and apply progress'
Invoke-Git add -- 2-SharingAndMetadata/Dockerfile deploy/docker-compose.transactions.yml docs/transaction-deployment.md scripts/commit-transaction-checkpoint.ps1
Invoke-Git commit -m 'feat(deploy): add persistent three-replica metadata cluster and deployment guidance'
