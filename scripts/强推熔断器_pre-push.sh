#!/bin/bash
# 强推熔断器 v1 —— pre-push 钩子 (2026-11-29 用户指令: 处理IP泄漏不许强推, 强推必须先保命)
# 行为:
#   1. 推送时逐 ref 检查: 远端 sha 是否为本地 sha 的祖先(即本次推送会覆盖远端历史=实质强推)
#   2. 会覆盖 → 先把远端旧历史自动备份到本仓库 refs/backup/ (永不随删除清理), 再放行
#   3. 环境变量 FORCE_BLOCK=1 时改为直接拒绝(需人工移除钩子或清变量, 默认只备份不拦)
# 安装: cp 到 .git/hooks/pre-push && chmod +x
zero=0000000000000000000000000000000000000000
while read -r _local_ref local_sha remote_ref remote_sha; do
    [ "$remote_sha" = "$zero" ] && continue          # 新分支推送, 无覆盖
    [ "$local_sha" = "$zero" ] && continue           # 删除分支, 无覆盖
    if ! git merge-base --is-ancestor "$remote_sha" "$local_sha" 2>/dev/null; then
        ts=$(date '+%Y%m%d_%H%M%S')
        bk="refs/backup/强推备份_${ts}"
        if git push origin "${remote_sha}:${bk}" >/dev/null 2>&1; then
            echo "[熔断器] 检测到覆盖历史推送($remote_ref) → 远端旧历史已自动备份到 ${bk}" >&2
        else
            echo "[熔断器] 警告: 备份失败但本次推送将覆盖远端历史($remote_ref), 强烈建议中止" >&2
        fi
        if [ "${FORCE_BLOCK:-0}" = "1" ]; then
            echo "[熔断器] FORCE_BLOCK=1 已拒绝该推送. 人工确认后: FORCE_BLOCK=0 git push ..." >&2
            exit 1
        fi
    fi
done
exit 0
