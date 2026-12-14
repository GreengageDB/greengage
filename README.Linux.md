## For RHEL/Rocky 9:

Install dependencies using README.Rhel-Rocky.bash script:

```bash
sudo ./README.Rhel-Rocky.bash
```

## For Ubuntu 22.04 and 24.04:

Install dependencies.

```bash
sudo ./README.Ubuntu.bash
```

Set up the kernel parameters

```bash
sudo tee /etc/sysctl.d/90-greengage.conf << EOF
kernel.shmmni = 32768
kernel.msgmnb = 1048576
kernel.msgmax = 1048576
kernel.msgmni = 32768
net.core.netdev_max_backlog = 80000
net.core.rmem_default = 2097152
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
EOF
sudo sysctl -p /etc/sysctl.d/90-greengage.conf
```

Set up the user limits

```bash
sudo tee /etc/security/limits.d/90-greengage.conf << EOF
* soft nofile 1048576
* hard nofile 1048576
EOF
```

The limits are applied to new login sessions. Log in again before you
create the demo cluster.

These settings are enough for the demo cluster on a workstation. Dedicated
database hosts need additional settings for memory overcommit and the
process limit. They are described in the installation guide on
[docs.greengagedb.org](https://docs.greengagedb.org). For memory overcommit,
add these entries to `/etc/sysctl.d/90-greengage.conf`:

```ini
vm.overcommit_memory = 2
vm.overcommit_ratio = 95
```

## Common Platform Tasks:

Make sure that you add `/usr/local/lib` to `/etc/ld.so.conf`, then run command
`ldconfig`.

Use the same non-root account for the local build and demo cluster. The
cluster scripts need passwordless SSH to the local machine. If you do not
already have an SSH key, create one, then authorize its public key:

```bash
test -f ~/.ssh/id_ed25519 || ssh-keygen -t ed25519 -f ~/.ssh/id_ed25519
cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
```

Verify that you can ssh to your machine name without a password.

```bash
ssh -o StrictHostKeyChecking=accept-new -o BatchMode=yes "$(hostname)" :
```
