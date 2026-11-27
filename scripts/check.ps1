$ErrorActionPreference = "Stop"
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
    cargo test --release --locked -j 6
    if ($LASTEXITCODE) { throw "Rust tests failed" }
    & ./target/release/slt.exe
    if ($LASTEXITCODE) { throw "Corpus runner failed" }
    python scripts/differential.py
    if ($LASTEXITCODE) { throw "SQLite differential check failed" }
} finally {
    Pop-Location
}
