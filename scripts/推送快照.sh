#!/usr/bin/env bash
# 推送快照 v3.1 —— Gitee 主推两地（2026-11-28 用户指令：「GitHub 又抽风——换了他」）
#   通道A：主仓 git 历史 → Gitee zhipu5 main（主推，直连稳）；失败兜底 tempo zhipu_main（GitHub 降级灾备，绝不碰 tempo/main 用户数据）
#   通道B：主仓工作树镜像 → Gitee zhipu5「主仓镜像/」一级大目录（自 zhipu2 迁来；zhipu2 旧镜像冻结不再更新）
#   通道C：Gitee zhipu 主推（默认关闭——容量锁待用户梳理；恢复：ZHIPU_ENABLED=1）
# 铁律：凭据只脚本内用，绝不打印/不写文件/不进提交信息；推送前泄漏哨兵扫描。
set -uo pipefail
cd /home/z/my-project
BEIJING_NOW=$(TZ='Asia/Shanghai' date '+%F %T')

# ── 凭据自愈（回收常态化对策）：文件丢失时从 .git/config 带凭据 remote 静默重建 ──
# 注意 sed 锚点必须前后 .*（20261128 教训：丢锚点会把 URL 前后缀粘进密码）
if [ ! -f .gitee_推送凭据 ]; then
  cred_of() { git remote get-url "$1" 2>/dev/null | sed -nE 's#.*://[^:@/]+:([^@]+)@.*#\1#p'; }
  _zp=$(cred_of origin); _z2=$(cred_of zhipu2); _tp=$(cred_of tempo)
  if [ -n "$_zp" ] && [ -n "$_z2" ] && [ -n "$_tp" ]; then
    umask 077; printf 'zhipu_pass=%s\nzhipu2_pass=%s\ntempo_pat=%s\n' "$_zp" "$_z2" "$_tp" > .gitee_推送凭据
    chmod 600 .gitee_推送凭据; echo "凭据文件已自愈(从remote URL,内容未回显)"
  fi
fi

# ── 凭据读取（key=value 三行；只取值不回显）──
get_cred() { grep -E "^$1=" .gitee_推送凭据 2>/dev/null | head -1 | cut -d= -f2-; }
ZHIPU_PASS=$(get_cred zhipu_pass)
ZHIPU2_PASS=$(get_cred zhipu2_pass)
TEMPO_PAT=$(get_cred tempo_pat)
[ -n "$ZHIPU_PASS" ] && [ -n "$ZHIPU2_PASS" ] && [ -n "$TEMPO_PAT" ] || { echo "缺凭据且无法自愈"; exit 1; }

# ── 泄漏哨兵：暂存区出现任何凭据特征即中止（深刻教训防线）──
# 实现说明：特征用「GitHub PAT 形态正则」+「运行时从凭据文件取值精确匹配」，脚本内零密码常量（防哨兵自触发）
sentinel() {  # 用法: sentinel <仓库目录>；扫 staged diff
  local D="$1" hit=""
  hit=$(git -C "$D" diff --cached 2>/dev/null | grep -iE "github_pat_[A-Za-z0-9_]{20,}" | head -1 || true)
  if [ -n "$hit" ]; then echo "哨兵命中：$1 暂存区疑似 GitHub PAT 形态泄漏，中止推送"; return 1; fi
  local v
  for v in "$TEMPO_PAT" "$ZHIPU_PASS" "$ZHIPU2_PASS"; do
    [ -z "$v" ] && continue
    if git -C "$D" diff --cached 2>/dev/null | grep -qF -- "$v"; then
      echo "哨兵命中：$1 暂存区含真实凭据值，中止推送"; return 1
    fi
  done
  return 0
}

# ── 主仓提交（北京时间戳）──
git add -A
sentinel /home/z/my-project || exit 1
git commit -q -m "定时/手动推送快照 ${BEIJING_NOW}" 2>/dev/null || true
echo "本地提交就绪 ${BEIJING_NOW}"

# ── 通道A主推：Gitee zhipu5 main（完整历史）──
if timeout 240 git push zhipu5 main:main 2>/dev/null; then
  echo "通道A完成(zhipu5 main·主推)"
else
  echo "通道A主推失败，兜底 tempo zhipu_main ..."
  timeout 150 git push tempo main:zhipu_main 2>/dev/null && echo "通道A兜底完成(tempo zhipu_main)" || echo "通道A全失败——历史安全在本地,下轮自动补推"
fi

# ── 通道B：zhipu5「主仓镜像/」一级大目录（文件级快照，分支=镜像；main 分支留给通道A的 git 历史）──
if [ ! -d zhipu5镜像/.git ]; then
  echo "zhipu5 镜像仓缺失，静默克隆 ..."
  timeout 300 git clone --quiet --branch 镜像 "https://oauth2:${ZHIPU2_PASS}@gitee.com/zz237/zhipu5.git" zhipu5镜像 \
    || { timeout 300 git clone --quiet "https://oauth2:${ZHIPU2_PASS}@gitee.com/zz237/zhipu5.git" zhipu5镜像 \
        && git -C zhipu5镜像 checkout --orphan 镜像 2>/dev/null && git -C zhipu5镜像 rm -rf --quiet . 2>/dev/null; } \
    || { echo "zhipu5 克隆失败，通道B中止"; exit 0; }
fi
git ls-files --cached --others --exclude-standard -z \
  | while IFS= read -r -d '' f; do [ -f "$f" ] && printf '%s\0' "$f"; done > /tmp/镜像清单.lst
mkdir -p zhipu5镜像/主仓镜像
rsync -a --delete --from0 --files-from=/tmp/镜像清单.lst /home/z/my-project/ zhipu5镜像/主仓镜像/
git -C zhipu5镜像 add -A 主仓镜像
sentinel /home/z/my-project/zhipu5镜像 || { git -C zhipu5镜像 reset; exit 1; }
git -C zhipu5镜像 commit -q -m "主仓镜像同步 ${BEIJING_NOW}（通道B·zhipu5镜像分支）" 2>/dev/null || true
if timeout 300 git -C zhipu5镜像 push origin 镜像:镜像 2>/dev/null; then
  echo "通道B完成(zhipu5 镜像分支·主仓镜像/)"
else
  echo "通道B推送失败——镜像保留本地 zhipu5镜像（下次自动补推）"
fi

# ── 通道C：gitee zhipu 主推（默认关，容量锁解除后 ZHIPU_ENABLED=1 恢复）──
if [ "${ZHIPU_ENABLED:-0}" = "1" ]; then
  if timeout 180 git push "https://oauth2:${ZHIPU_PASS}@gitee.com/zz237/zhipu.git" main:main 2>/dev/null; then
    echo "通道C完成(gitee zhipu)"
  else
    echo "通道C失败(gitee zhipu 仍拒收)"
  fi
else
  echo "通道C跳过(gitee zhipu 容量锁期，ZHIPU_ENABLED=1 可恢复)"
fi
echo "Gitee主推两地流程结束 ${BEIJING_NOW}"
