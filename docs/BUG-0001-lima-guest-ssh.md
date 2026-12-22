# BUG-0001: Lima guest SSH key authorization fails on first boot

## Symptom
The `everett` Lima instance (vz, nestedVirtualization, aarch64, Ubuntu 24.04) boots and sshd is reachable on `127.0.0.1:60022`, but publickey auth is rejected for both `adm` and `root`:
```
adm@127.0.0.1: Permission denied (publickey).
```
ssh offers the correct key (`/Users/adm/.lima/_config/user`, ED25519 SHA256:8pn0pwOkkMSFMMp1fLi0g9S2DnspAbf4cv5vvvge/p4) but the guest rejects it. `Authentications that can continue: publickey` — no password fallback.

## Attempted fixes (all failed)
1. Custom `cloud-config.yaml` with `ssh-authorized-keys` for user `adm` — key never appeared in `~/.ssh/authorized_keys`.
2. `ssh.loadDotSSHPubKeys: true` in lima.yaml — not honored.
3. `provision: [{mode: boot, script: ...}]` appending the key to `$HOME/.ssh/authorized_keys` — not applied on start/restart.
4. `provision: [{mode: system, script: ...}]` writing the key for `adm`, `ubuntu`, and `root`, plus enabling `PubkeyAuthentication yes` in sshd and restarting sshd — not applied.
5. Fresh instance recreate with the `mode: system` provision script included from first boot — still rejected after ~25 min total across attempts.

## Root cause (hypothesis)
cloud-init is either not completing provisioning before sshd starts, or it overwrites `authorized_keys` after the provision script runs, or sshd `PubkeyAuthentication` is disabled by default and the `mode: system` sed didn't take effect. Cannot confirm because there is **no console/serial access**:
- `default_ep.sock` and `default_fd.sock` are protocol sockets (no TTY output; `nc`/`python` connect but return no data).
- `limactl shell` / `lima` fail with publickey denial (same root cause).
- `screen` cannot attach to a unix socket.

Without guest shell access we cannot inspect `/var/log/cloud-init-output.log`, `/var/log/syslog`, or `/home/adm/.ssh/authorized_keys` inside the guest.

## Impact
Blocks M0 Day 3-6 spikes that require running inside the guest:
- uffd pager spike (guest resumes with lazy memory)
- ublk/NBD spike (VM boots from a Go-served disk)
- two clones in separate netns
- diff snapshot / dirty tracking measurements
- Firecracker boot/pause/snapshot/restore from Go
- `/dev/kvm` verification inside the guest

Host-side Go implementation is unaffected and proceeds (all packages build/vet/test clean).

## Workarounds to try (tomorrow)
1. Use `limactl copy-file` / `lima` file push to inject `authorized_keys` directly into the guest disk without ssh.
2. Boot with `plain: true` + a custom `provision` that writes the key, avoiding cloud-init entirely.
3. Attach a secondary disk with a pre-authorized `authorized_keys` and mount it.
4. Install `swtpm`/serial console via a different vmType (qemu) to get TTY output.
5. Verify `/dev/kvm` exists in the guest via a cloud-init `runcmd` that writes to a file on the mounted host share (`~/Documents/Repos/everett`).

## Related
docs/architecture.md (reference platform: Lima + nested virt), docs/roadmap.md (M0 Day 1-2 prerequisites), spec/cut.tla
