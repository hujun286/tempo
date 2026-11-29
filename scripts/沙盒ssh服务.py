#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
沙盒SSH服务 v0.1 —— 用户态方案(沙盒无root)
1) asyncssh 服务监听 sandbox:2222 (公钥登录: 用户key + 代理key)
2) paramiko 反向转发: KVM:22022 -> sandbox:2222 (外网入口: ssh -p 22022 z@47.238.226.96)
3) 隧道掉线自动重连
用法: nohup python3 scripts/沙盒ssh服务.py > /tmp/沙盒ssh服务.log 2>&1 &
"""
import asyncio, pathlib, threading, time, subprocess, sys
import asyncssh
import paramiko

ROOT = pathlib.Path("/home/z/my-project")
KV = ROOT / ".ssh_kv"
HOSTKEY = KV / "host_ed25519_key"
AUTH_KEYS = KV / "authorized_users"
KVM_HOST, KVM_PORT, TUNNEL_PORT, LOCAL_PORT = "47.238.226.96", 22, 22022, 2222

def ensure_keys():
    KV.mkdir(exist_ok=True)
    if not HOSTKEY.exists():
        asyncssh.generate_private_key("ssh-ed25519").write_private_key(str(HOSTKEY))
        HOSTKEY.chmod(0o600)
    lines = []
    p = KV / "id_ed25519_kvm.pub"
    if p.exists():
        lines.append(p.read_text().strip())
    USER = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGUmdDFTJRKUnH8CnADMGPlnfbcQAe2ETz3DC2q6+QhI zhai-user"
    lines.append(USER)
    AUTH_KEYS.write_text("\n".join(lines) + "\n")

# ---------- asyncssh 服务端 ----------
async def handle_client(process: asyncssh.SSHServerProcess):
    who = process.get_extra_info("username") or "?"
    peer = process.get_extra_info("peername")
    peer = peer[0] if peer else "?"
    print(f"[ssh] 登录 user={who} from={peer} cmd={process.command!r}", flush=True)
    cwd = str(ROOT)
    try:
        if process.command:  # ssh xxx@host '命令' 直接执行
            r = subprocess.run(process.command, shell=True, capture_output=True,
                               text=True, cwd=cwd, timeout=120)
            process.stdout.write(r.stdout or "")
            process.stderr.write(r.stderr or "")
            process.exit(r.returncode)
            return
        # 交互式 REPL（行命令模式）
        process.stdout.write(
            "=== 期权量化沙盒 (行命令模式, exit 退出) ===\n"
            "cwd=/home/z/my-project, 试试: ls zhipu6工作仓  tail -5 zhipu6工作仓/期权量化平台/产出/跑通报告_20261128.md\n")
        async for line in process.stdin:
            cmd = line.rstrip("\n").strip()
            if cmd in ("exit", "quit"):
                process.stdout.write("再见\n")
                break
            if not cmd:
                process.stdout.write("$ ")
                continue
            try:
                r = subprocess.run(cmd, shell=True, capture_output=True,
                                   text=True, cwd=cwd, timeout=120)
                out = r.stdout + (("\n[stderr]\n" + r.stderr) if r.stderr else "")
                process.stdout.write(out or "(无输出)\n")
            except subprocess.TimeoutExpired:
                process.stdout.write("(命令超时120s)\n")
            process.stdout.write("$ ")
        process.exit(0)
    except Exception as e:
        print("[ssh] 会话异常:", str(e)[:200], flush=True)
        try: process.exit(1)
        except Exception: pass

class Server(asyncssh.SSHServer):
    def password_auth_supported(self):
        return False
    def validate_public_key(self, username, key):
        allowed = AUTH_KEYS.read_text().split()
        try:
            blob = key.export_public_key().decode().split()[1]
        except Exception:
            return False
        return blob in allowed
    def session_requested(self):
        return handle_client

async def ssh_server():
    await asyncssh.listen(
        host="127.0.0.1", port=LOCAL_PORT,
        server_host_keys=[str(HOSTKEY)],
        authorized_client_keys=str(AUTH_KEYS),
        process_factory=handle_client,
        allow_scp=True, sftp_factory=True,
    )
    print(f"[ssh] asyncssh 服务就绪 127.0.0.1:{LOCAL_PORT}", flush=True)
    await asyncio.Event().wait()

# ---------- paramiko 反向转发 ----------
def _pipe(chan, sock):
    try:
        while True:
            data = chan.recv(65536)
            if not data: break
            sock.sendall(data)
    except Exception: pass
    finally:
        try: chan.close()
        except Exception: pass
        try: sock.close()
        except Exception: pass

def _reverse_handler(chan, origin, server_port):
    try:
        sock = __import__("socket").create_connection(("127.0.0.1", LOCAL_PORT), timeout=5)
        threading.Thread(target=_pipe, args=(chan, sock), daemon=True).start()
        _sock_to_chan(sock, chan)
    except Exception as e:
        print("[隧道] 转发失败:", str(e)[:100], flush=True)
        try: chan.close()
        except Exception: pass

def _sock_to_chan(sock, chan):
    try:
        while True:
            data = sock.recv(65536)
            if not data: break
            chan.sendall(data)
    except Exception: pass
    finally:
        try: sock.close()
        except Exception: pass
        try: chan.close()
        except Exception: pass

def tunnel_loop():
    keyp = str(KV / "id_ed25519_kvm")
    while True:
        try:
            t = paramiko.Transport((KVM_HOST, KVM_PORT))
            t.connect(username="root", pkey=paramiko.Ed25519Key.from_private_key_file(keyp))
            t.request_port_forward("", TUNNEL_PORT, _reverse_handler)
            print(f"[隧道] KVM:{TUNNEL_PORT} -> 沙盒:{LOCAL_PORT} 已建立", flush=True)
            while t.is_active():
                time.sleep(15)
        except Exception as e:
            print("[隧道] 异常:", str(e)[:120], flush=True)
        finally:
            try: t.close()
            except Exception: pass
        print("[隧道] 15秒后重连", flush=True)
        time.sleep(15)

if __name__ == "__main__":
    ensure_keys()
    threading.Thread(target=tunnel_loop, daemon=True).start()
    asyncio.run(ssh_server())
