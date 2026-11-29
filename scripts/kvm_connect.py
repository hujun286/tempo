#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
KVM 连接器 v0.1 —— 沙盒无root的用户态SSH方案(paramiko)
用法: python3 kvm_connect.py "<远程命令>"   或   python3 kvm_connect.py --sftp 本地路径 远端路径
凭据: .kvm_凭据(0600, gitignored, 永不回显)
"""
import os, sys, stat, pathlib
import paramiko

KVM_HOST, KVM_PORT = "47.238.226.96", 22
ROOT = pathlib.Path("/home/z/my-project")
CRED = ROOT / ".kvm_凭据"
KEYDIR = ROOT / ".ssh_kv"
KEYPRIV = KEYDIR / "id_ed25519_kvm"
KEYPUB = KEYDIR / "id_ed25519_kvm.pub"
USER_PUBKEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGUmdDFTJRKUnH8CnADMGPlnfbcQAe2ETz3DC2q6+QhI user@host"

def ensure_key():
    KEYDIR.mkdir(exist_ok=True)
    if KEYPRIV.exists():
        return
    import cryptography.hazmat.primitives.asymmetric.ed25519 as ed
    from cryptography.hazmat.primitives import serialization
    k = ed.Ed25519PrivateKey.generate()
    KEYPRIV.write_bytes(k.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.OpenSSH,
        serialization.NoEncryption()))
    KEYPRIV.chmod(0o600)
    pub = b"ssh-ed25519 " + k.public_key().public_bytes(
        serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH) + b" sandbox-agent\n"
    KEYPUB.write_bytes(pub)

def get_password():
    return CRED.read_text().strip() if CRED.exists() else os.environ.get("KVM_PASS", "")

def client():
    ensure_key()
    c = paramiko.SSHClient()
    c.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    # 先试密钥后试密码
    try:
        c.connect(KVM_HOST, KVM_PORT, username="root",
                  pkey=paramiko.Ed25519Key.from_private_key_file(str(KEYPRIV)),
                  timeout=20, banner_timeout=20)
    except paramiko.AuthenticationException:
        c.connect(KVM_HOST, KVM_PORT, username="root",
                  password=get_password(), timeout=20, banner_timeout=20)
    return c

def run(cmd):
    c = client()
    _, out, err = c.exec_command(cmd, timeout=120)
    o, e = out.read().decode(errors="replace"), err.read().decode(errors="replace")
    code = out.channel.recv_exit_status()
    c.close()
    return code, o, e

def setup():
    ensure_key()
    c = client()
    mypub = KEYPUB.read_text().strip()
    cmds = [
        "mkdir -p /root/zhipu /root/.ssh && chmod 700 /root/.ssh",
        # authorized_keys 去重合并(我的key+用户key)，不覆盖已有
        "grep -qxF '%s' /root/.ssh/authorized_keys 2>/dev/null || echo '%s' >> /root/.ssh/authorized_keys" % (mypub, mypub),
        "grep -qxF '%s' /root/.ssh/authorized_keys 2>/dev/null || echo '%s' >> /root/.ssh/authorized_keys" % (USER_PUBKEY, USER_PUBKEY),
        "chmod 600 /root/.ssh/authorized_keys",
        "mkdir -p /root/zhipu/bin_编译产物 /root/zhipu/sandbox备份 /root/zhipu/下载缓存",
    ]
    for cmd in cmds:
        _, out, err = c.exec_command(cmd, timeout=30)
        err.read()
    _, out, _ = c.exec_command("cat /root/.ssh/authorized_keys | awk '{print $1, $3}' ; echo --- ; ls -la /root/zhipu/ ; echo --- ; uname -m ; nproc ; free -g | head -2 ; df -h / | tail -1", timeout=30)
    print(out.read().decode(errors="replace"))
    c.close()

def sftp_put(local, remote):
    c = client()
    s = c.open_sftp()
    s.put(local, remote)
    st = s.stat(remote)
    print(f"传输完成 {remote} {st.st_size} 字节")
    s.close(); c.close()

def sftp_get(remote, local):
    c = client()
    s = c.open_sftp()
    s.get(remote, local)
    print(f"取回完成 {local} {os.path.getsize(local)} 字节")
    s.close(); c.close()

if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "--sftp-put":
        sftp_put(sys.argv[2], sys.argv[3])
    elif len(sys.argv) >= 3 and sys.argv[1] == "--sftp-get":
        sftp_get(sys.argv[2], sys.argv[3])
    elif len(sys.argv) >= 2 and sys.argv[1] == "--setup":
        setup()
    else:
        code, o, e = run(sys.argv[1] if len(sys.argv) > 1 else "hostname; uptime")
        print(o)
        if e: print("[stderr]", e[:500], file=sys.stderr)
        sys.exit(code)
