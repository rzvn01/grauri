#!/bin/bash
# Creates an NFS 4.1 server and two independent clients (network namespaces
# "node1" and "node2") on one Linux machine. Needs root.
set -e
EXPORT=/srv/grauri-test
mkdir -p /etc/exports.d $EXPORT /mnt/node1 /mnt/node2
modprobe -a nfs nfsd
sysctl -qw net.ipv4.ip_forward=1
mountpoint -q /proc/fs/nfsd || mount -t nfsd nfsd /proc/fs/nfsd
if ! mountpoint -q /mnt/node1; then
    systemctl stop nfs-server
    echo 10 > /proc/fs/nfsd/nfsv4leasetime
    echo 10 > /proc/fs/nfsd/nfsv4gracetime
fi
for i in 1 2; do
    ip netns list | grep -qw node$i && continue
    ip netns add node$i
    ip link add vsrv$i type veth peer name eth0 netns node$i
    ip addr add 10.213.$i.1/24 dev vsrv$i
    ip link set vsrv$i up
    ip -n node$i addr add 10.213.$i.2/24 dev eth0
    ip -n node$i link set eth0 up
    ip -n node$i link set lo up
    # The nodes reach each other through this machine.
    ip -n node$i route add default via 10.213.$i.1
    # Same hostname on both clients: without this the server sees one machine.
    ip netns exec node$i sh -c "echo grauri-node$i > /sys/fs/nfs/net/nfs_client/identifier"
done
# Docker drops what goes from one network to another, and the nodes talk to each other here.
if command -v iptables > /dev/null; then
    iptables -w -C FORWARD -s 10.213.0.0/16 -d 10.213.0.0/16 -j ACCEPT 2> /dev/null ||
        iptables -w -I FORWARD -s 10.213.0.0/16 -d 10.213.0.0/16 -j ACCEPT
fi
echo "$EXPORT 10.213.0.0/16(rw,sync,no_subtree_check,no_root_squash,fsid=77)" > /etc/exports.d/grauri.exports
systemctl start rpcbind nfs-server
exportfs -ra
for i in 1 2; do
    mountpoint -q /mnt/node$i || nsenter --net=/run/netns/node$i \
        mount -t nfs4 -o vers=4.1,hard,timeo=20,clientaddr=10.213.$i.2 10.213.$i.1:$EXPORT /mnt/node$i
done
grep nfs4 /proc/mounts
