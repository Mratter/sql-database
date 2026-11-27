$ErrorActionPreference = "Stop"
$savedEnvironment = @{}
foreach ($key in "CARGO_HOME", "RUSTUP_HOME", "PATH", "RUST_TEST_THREADS") {
    $savedEnvironment[$key] = [Environment]::GetEnvironmentVariable($key)
}
Push-Location (Join-Path $PSScriptRoot "..")
try {
    # Keep the crate registry in the workspace on the shared machine.
    $env:CARGO_HOME = Join-Path $PWD "vendor/cargo"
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
    python scripts/differential.py
    if ($LASTEXITCODE) { throw "SQLite differential check failed" }
    if ($corpusExit) { throw "Corpus runner failed" }
    foreach ($suite in "oracles", "wire", "campaign", "transactions", "live_cluster", "workloads", "status") {
        python "scripts/$suite.py"
        if ($LASTEXITCODE) { throw "$suite failed" }
    }
} finally {
    foreach ($key in $savedEnvironment.Keys) {
        [Environment]::SetEnvironmentVariable($key, $savedEnvironment[$key])
    }
    Pop-Location
}
