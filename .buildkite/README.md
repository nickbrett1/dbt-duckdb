# Buildkite

See `pipeline.yml` (the header explains the port from CircleCI). Secrets
are injected with `doppler run` using the agent's DOPPLER_TOKEN; the toolchain
install lives in `scripts/setup-toolchain.sh`.

Agent prerequisites: `plugins-path` in buildkite-agent.cfg, Docker, and the
shared queue named `linux-ci` (x86_64 agents natively, Mac spillover emulated;
the old `mac-studio-linux` queue was retired in the fleet migration).
