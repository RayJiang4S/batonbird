# BatonBird contributor rules

- Build the CLI and library in Rust. Keep real accounts, paths, state, conversation text and tokens out of this repository and tests.
- Work offline with synthetic fixtures. No production connections, direct messages, release, or deployment in development.
- For each behavior change in either implementation, record its expected behavior and a regression case. Track the corresponding change or an explicit gap in the migration ledger. A known defect needs a correction and an explicit regression case.
- Treat permission checks and session selection separately. Fail closed on missing authority. Never retry a side effect with an ambiguous outcome automatically.
- Use an isolated build directory. Run cargo fmt --check, cargo clippy --offline --all-targets -- -D warnings and cargo test --offline before integration.
- Benchmark new capabilities, interaction models, security boundaries, and architecture changes against established industry standards and mature open-source precedents (for example, Discord/Slack app norms, IAM/RFC 8693 delegation models, OWASP Agentic AI guidance, and peer bot bridges) before coding; explicitly document what is adopted, why it fits BatonBird's lightweight zero-dependency design, and what heavier mechanisms are deliberately omitted.
