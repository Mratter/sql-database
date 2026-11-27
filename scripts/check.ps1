$ErrorActionPreference = "Stop"
$savedEnvironment = @{}
foreach ($key in "CARGO_HOME", "RUSTUP_HOME", "PATH", "RUST_TEST_THREADS", "UV_CACHE_DIR") {
    $savedEnvironment[$key] = [Environment]::GetEnvironmentVariable($key)
}
Push-Location (Join-Path $PSScriptRoot "..")
try {
    # Keep the crate registry in the workspace on the shared machine.
    $env:CARGO_HOME = Join-Path $PWD "vendor/cargo"
    $env:UV_CACHE_DIR = "E:\Flagships\_cache\uv"
    if (Test-Path "vendor/rustup/toolchains") {
        $env:RUSTUP_HOME = Join-Path $PWD "vendor/rustup"
        $env:PATH = "$(Join-Path $env:CARGO_HOME bin);$env:PATH"
    }
    $env:RUST_TEST_THREADS = "6"
    python scripts/fetch.py
    if ($LASTEXITCODE) { throw "Corpus verification failed" }
    cargo build --release --locked -j 6
    if ($LASTEXITCODE) { throw "Build failed" }
    cargo test --release --locked -j 6 | Tee-Object -FilePath results/rust-tests.txt
    if ($LASTEXITCODE) { throw "Rust tests failed" }
    & ./target/release/slt.exe
    $corpusExit = $LASTEXITCODE
    python scripts/corpus_oracle.py
    if ($LASTEXITCODE) { throw "Corpus error replay failed" }
    python scripts/differential.py
    if ($LASTEXITCODE) { throw "SQLite differential check failed" }
    # Complete the independent judges even when the pinned expectations disagree with SQLite.
    foreach ($suite in "oracles", "wire", "storage_scale", "campaign", "transactions", "live_cluster", "throughput", "workloads", "status") {
        python "scripts/$suite.py"
        if ($LASTEXITCODE) { throw "$suite failed" }
    }
    if ($corpusExit) { throw "Corpus runner failed; see results/sqllogictest.json" }
} finally {
    foreach ($key in $savedEnvironment.Keys) {
        [Environment]::SetEnvironmentVariable($key, $savedEnvironment[$key])
    }
    Pop-Location
}
