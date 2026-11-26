#!/usr/bin/env bash
# 演示“同一构建反复重跑 -> 行/分支间歇漏测”的诊断 API 全流程（纯 curl）。
#
# 用法：
#   ./demo/diagnose.sh
#   BASE_URL=http://other:8000 ./demo/diagnose.sh
#
# 脚本每次生成唯一 build_id，可对同一服务反复执行。
#
# 数据设计见 demo/flaky_manifest.json 与 flaky_shard*_attempt*.json：
#   行4   漏 中 中        （attempt1..3）
#   行7   中 漏 漏
#   行5   中 漏 中        （间歇，但 shard1 现行也命中 -> 诊断排除）
#   分支3->4 中 漏 漏
#   分支3->5 漏 中 中
#   分支7->8 中 漏 中     （间歇，但 shard1 现行也命中 -> 诊断排除）
#   行1/2/3/6、分支6->7 三次全中；行8 三次全漏（从不命中）-> 均不列出
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"
HERE="$(cd "$(dirname "$0")" && pwd)"
BUILD="flaky-demo-$(date +%s)"
SHARD=0
FILE="src/flaky.py"

hr()   { printf '\n\033[1;36m========== %s ==========\033[0m\n' "$1"; }
note() { printf '\033[1;33m-- %s\033[0m\n' "$1"; }
pp() {
  python3 -c 'import sys,json; print(json.dumps(json.load(sys.stdin), ensure_ascii=False, indent=2))'
}
post_report() { # shard attempt file
  curl -sS -X POST \
    "$BASE_URL/builds/$BUILD/shards/$1/attempts/$2" \
    -H 'Content-Type: application/json' -d @"$3" | pp
}
diagnose() {
  curl -sS "$BASE_URL/builds/$BUILD/diagnose/$FILE?shard=$SHARD"
}
show_diagnosis() {
  diagnose | pp
}
compact() { # 把诊断压缩成易读结论（Python 代码只用双引号，便于包在 bash 单引号里）
  diagnose | python3 -c '
import sys, json
d = json.load(sys.stdin)
print("attempts =", d["attempts"],
      "| sufficient_evidence =", d["sufficient_evidence"],
      "| complete =", d["complete"])
if d.get("message"):
    print("message:", d["message"])
if d.get("warning"):
    print("warning:", d["warning"])
for x in d["flaky_lines"]:
    print("  line", x["line_no"],
          "hit=", x["hit_attempts"],
          "miss=", x["missed_attempts"],
          "currently_covered_overall=", x["currently_covered_overall"])
for x in d["flaky_branches"]:
    print("  branch", x["branch"],
          "hit=", x["hit_attempts"],
          "miss=", x["missed_attempts"],
          "currently_covered_overall=", x["currently_covered_overall"])
'
}

# 0. 健康检查 ---------------------------------------------------------------
hr "0. 健康检查 $BASE_URL/health"
curl -sS "$BASE_URL/health" | pp

# 1. 登记本次唯一构建 --------------------------------------------------------
hr "1. 登记构建 $BUILD（2 分片 + 登记文件 $FILE）"
MANIFEST_TMP="$(mktemp)"
trap 'rm -f "$MANIFEST_TMP"' EXIT
sed "s/flaky-demo-001/$BUILD/" "$HERE/flaky_manifest.json" > "$MANIFEST_TMP"
curl -sS -X POST "$BASE_URL/builds" \
  -H 'Content-Type: application/json' -d @"$MANIFEST_TMP" | pp

# 2. 仅 attempt1 -> 证据不足 -------------------------------------------------
hr "2. shard0 上报 attempt1（窗口仅 1 次 -> 证据不足）"
post_report 0 1 "$HERE/coverage_reports/flaky_shard0_attempt1.json"
note "诊断：sufficient_evidence 应为 false，明细为空"
compact

# 3. attempt2 -> 出现间歇条目 ------------------------------------------------
hr "3. shard0 上报 attempt2（窗口 [1,2]，开始有证据）"
post_report 0 2 "$HERE/coverage_reports/flaky_shard0_attempt2.json"
note "此时 shard1 尚未上报（complete=false），行5 与分支7->8 暂未被其他分片排除"
compact

# 4. 同号重发不占名额 --------------------------------------------------------
hr "4. 同号重发 attempt2 -> duplicate_unchanged，窗口仍是 [1,2]"
post_report 0 2 "$HERE/coverage_reports/flaky_shard0_attempt2.json"
curl -sS "$BASE_URL/builds/$BUILD/shards/0/history" | pp

# 5. 更旧尝试号被拒 ----------------------------------------------------------
hr "5. 重发更旧的 attempt1 -> 期望 HTTP 409，窗口不动"
curl -sS -o /tmp/diag_demo_409.json -w 'HTTP %{http_code}\n' -X POST \
  "$BASE_URL/builds/$BUILD/shards/0/attempts/1" \
  -H 'Content-Type: application/json' \
  -d @"$HERE/coverage_reports/flaky_shard0_attempt1.json"
cat /tmp/diag_demo_409.json | pp || true
rm -f /tmp/diag_demo_409.json

# 6. attempt3 + shard1 收齐 -> 其他分片命中排除 -------------------------------
hr "6. shard0 上报 attempt3，shard1 上报 attempt1 -> 收齐"
post_report 0 3 "$HERE/coverage_reports/flaky_shard0_attempt3.json"
post_report 1 1 "$HERE/coverage_reports/flaky_shard1_attempt1.json"
note "最终诊断（窗口 [1,2,3]）：行5、分支7->8 因 shard1 现行也命中而排除；"
note "应只剩 行4/行7 与 分支[3,4]/[3,5]，并标明各自命中/漏测的尝试号"
show_diagnosis
note "压缩视图："
compact

# 7. 与未覆盖查询对照 --------------------------------------------------------
hr "7. 对照：当前聚合未覆盖项（行7、行8、分支3->4 等）"
curl -sS "$BASE_URL/builds/$BUILD/uncovered/$FILE" | pp

# 8. attempt4 -> 窗口滑动，最旧证据退出 --------------------------------------
hr "8. shard0 上报 attempt4 -> 最近3次窗口滑为 [2,3,4]，attempt1 被裁剪"
post_report 0 4 "$HERE/coverage_reports/flaky_shard0_attempt4.json"
curl -sS "$BASE_URL/builds/$BUILD/shards/0/history" | pp
note "行4 唯一漏测在 attempt1，滑出后窗口内全中 -> 不再列为间歇；"
note "行7 变成 attempt4 命中、attempt2/3 漏测；分支标记相应更新"
compact

# 9. POST 形态等价入口 -------------------------------------------------------
hr "9. POST /builds/$BUILD/diagnose（JSON 请求体，等价入口）"
curl -sS -X POST "$BASE_URL/builds/$BUILD/diagnose" \
  -H 'Content-Type: application/json' \
  -d "{\"shard\":$SHARD,\"path\":\"$FILE\"}" | pp

printf '\n\033[1;32m演示完成。BUILD=%s （数据保留在服务端，可继续在 /docs 或 curl 中查看）\033[0m\n' "$BUILD"
