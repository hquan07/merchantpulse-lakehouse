#!/bin/sh
# Giữ khóa máy chủ SFTP cố định qua các lần tạo lại container và công bố phần công khai cho Airflow.
# Khóa riêng chỉ nằm trong volume của sftp; Airflow nhận known_hosts qua volume chỉ đọc, không qua mạng.
set -eu
umask 077
[ -s /host-keys/ssh_host_ed25519_key ] || ssh-keygen -q -t ed25519 -f /host-keys/ssh_host_ed25519_key -N ''
cp /host-keys/ssh_host_ed25519_key /host-keys/ssh_host_ed25519_key.pub /etc/ssh/
rm -f /etc/ssh/ssh_host_rsa_key /etc/ssh/ssh_host_rsa_key.pub
sed -i '/ssh_host_rsa_key/d' /etc/ssh/sshd_config
echo "sftp $(cut -d' ' -f1,2 /host-keys/ssh_host_ed25519_key.pub)" > /known-hosts/.new
chmod 644 /known-hosts/.new
mv /known-hosts/.new /known-hosts/known_hosts
