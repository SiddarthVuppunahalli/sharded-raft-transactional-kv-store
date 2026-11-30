# Run once from your own terminal after reviewing this checkpoint. Never pushes.
$ErrorActionPreference = 'Stop'
function Invoke-CheckpointGit {
    param([Parameter(ValueFromRemainingArguments = $true)][string[]]$Arguments)
    & git @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Git operation failed: $Arguments" }
}
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    $branch = & git branch --show-current
    if ($LASTEXITCODE -ne 0 -or $branch -ne 'siddarth/distributed-transactions') {
        throw 'Switch to siddarth/distributed-transactions before committing.'
    }
    & git diff --cached --quiet
    if ($LASTEXITCODE -ne 0) { throw 'Existing staged changes found. Review them before running this script.' }
    & go test ./... -timeout=120s
    if ($LASTEXITCODE -ne 0) { throw 'Full Go suite failed; no commits were made.' }
    & go vet ./...
    if ($LASTEXITCODE -ne 0) { throw 'Go vet failed; no commits were made.' }

    Invoke-CheckpointGit add -- transactions/metadata_http.go transactions/metadata_http_test.go transactions/record.go transactions/journal_http.go docs/metadata-handoff.md
    Invoke-CheckpointGit commit -m 'feat(metadata): add typed transaction contract and routing clients'

    Invoke-CheckpointGit add -- proto/kv/v1/kv.proto api/kvpb/kv.pb.go transactions/id.go client/client.go client/transaction_test.go
    Invoke-CheckpointGit commit -m 'feat(api): retain stable transaction IDs across RPC retries'

    Invoke-CheckpointGit add -- transactions/coordinator.go transactions/mvcc.go transactions/participant_grpc.go multiraft/transaction_storage.go multiraft/pebble_storage.go server/node.go server/services.go server/http.go server/participant_rpc.go server/transactions.go server/transactions_test.go server/transaction_visibility_test.go cmd/kvnode/main.go deploy/docker-compose.transactions.yml docs/transaction-protocol.md docs/transactions-plan.md docs/transaction-deployment.md scripts/commit-public-transactions-checkpoint.ps1
    Invoke-CheckpointGit commit -m 'feat(txn): wire public coordinator recovery and versioned KV operations'
    Invoke-CheckpointGit status --short
    Invoke-CheckpointGit log -3 --oneline
} finally {
    Pop-Location
}
