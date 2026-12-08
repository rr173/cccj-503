#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
unique_index_recovery.py —— 唯一值反查索引的跨进程 / 崩溃 / WAL 端到端测试。

覆盖：
  A. 已有库冲突建立失败并报告 base64 冲突键；失败后可写；修正后用原
     build_id（先 index-start 持久化，再 index-build）完成；新进程反查；
     生效后冲突写入整笔失败且无副作用；CLI 批次交换。
  B. 索引生效事务提交后注入 _exit(137)（应答丢失）：重开 status=ready，
     反查与数据对应同一完整结果；随后索引生效后的 Put 提交后注入崩溃，
     重开仍能反查到已应答（实际已提交）写入。
  C. 慢速建立过程中 SIGKILL：重开状态仍为 building 且原 build_id 不变；
     用同一 ID 快速恢复完成，1000 个键全部可反查。
  D. ready 索引库的 WAL 尾部追加垃圾/残缺物理记录：重开索引仍 ready，
     已确认写入与 R 映射一致，恢复后新写入正常。

仅使用 Python 标准库；运行：python3 -I tests/unique_index_recovery.py
"""

import base64
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
DIRREG_DIR = HERE.parent
CLI = DIRREG_DIR / "dirreg_cli"

FAILURES = []
CHECKS = 0


def check(cond, msg):
    global CHECKS
    CHECKS += 1
    if not cond:
        FAILURES.append(msg)
        print(f"  FAIL: {msg}", file=sys.stderr)


def run(cmd, env=None, timeout=300):
    p = subprocess.run(
        [str(c) for c in cmd],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        timeout=timeout,
    )
    out = p.stdout.decode("utf-8", "replace")
    err = p.stderr.decode("utf-8", "replace")
    return p.returncode, out, err


def ensure_cli():
    if not CLI.exists():
        print("building dirreg_cli ...")
        rc, out, err = run(["make", "-C", str(DIRREG_DIR), "dirreg_cli"],
                           timeout=600)
        if rc != 0:
            print(out)
            print(err, file=sys.stderr)
            raise SystemExit("failed to build dirreg_cli")


STATUS_RE = re.compile(
    r"INDEX_STATUS phase=(?P<phase>\w+) build=(?P<build>\S*) "
    r"scanned=(?P<scanned>\d+) keys=(?P<keys>\d+) conflicts=(?P<conflicts>\d+)")
CONFLICT_RE = re.compile(r"^CONFLICT_B64\t(\S+)\t(\S+)\t(\S+)$", re.M)
LOOKUP_RE = re.compile(r"LOOKUP_OK key_b64=([A-Za-z0-9+/=]+)")


def status(db):
    rc, out, err = run([CLI, db, "index-status"])
    check(rc == 0, f"index-status failed rc={rc}: {err}")
    m = STATUS_RE.search(out)
    check(m is not None, f"bad status output: {out!r} {err!r}")
    return m, out, err


def lookup(db, value):
    rc, out, err = run([CLI, db, "index-lookup", value])
    m = LOOKUP_RE.search(out)
    key = base64.b64decode(m.group(1)) if m else None
    return rc, key, out, err


def expect_lookup(db, value, expected_key):
    rc, key, out, err = lookup(db, value)
    check(rc == 0 and key is not None and key.decode("utf-8", "replace") ==
          expected_key,
          f"lookup {value!r} -> rc={rc} key={key!r} expected {expected_key!r}; "
          f"out={out!r} err={err!r}")


def write_spec(path, pairs):
    lines = []
    for key, value in pairs:
        lines.append(f"PUT\t{key}\t{value}\n")
    path.write_text("".join(lines), encoding="utf-8")


def case_workflow(root):
    print("[A] conflict -> fix -> original build id resume -> enforced writes/swap")
    db = root / "workflow_db"

    rc, out, err = run([CLI, db, "put", "k1", "shared-value"])
    check(rc == 0, f"A put k1 failed: {err}")
    rc, out, err = run([CLI, db, "put", "k2", "shared-value"])
    check(rc == 0, f"A put k2 failed: {err}")
    rc, out, err = run([CLI, db, "put", "k3", "unique-three"])
    check(rc == 0, f"A put k3 failed: {err}")

    rc, out, err = run([CLI, db, "index-enable"])
    check(rc == 1, f"A enable conflict expected rc=1, got {rc}: {out} {err}")
    check("INDEX_BUILD phase=failed" in out, f"A missing failed result: {out}")
    conflicts = []
    for m in CONFLICT_RE.finditer(out):
        value = base64.b64decode(m.group(1))
        ka = base64.b64decode(m.group(2)).decode()
        kb = base64.b64decode(m.group(3)).decode()
        conflicts.append((value, ka, kb))
    check(any(c[0] == b"shared-value" and {c[1], c[2]} == {"k1", "k2"}
              for c in conflicts),
          f"A conflict pair not reported correctly: {conflicts}")

    m, _, _ = status(db)
    check(m is not None and m.group("phase") == "failed",
          "A status should be failed")
    rc, key, out, err = lookup(db, "shared-value")
    check(rc == 1 and key is None and "not available" in err,
          f"A failed view reverse should be unavailable: rc={rc} out={out} err={err}")

    rc, out, err = run([CLI, db, "put", "k2", "changed-value"])
    check(rc == 0, f"A fix put failed: {err}")

    rc, out, err = run([CLI, db, "index-start", "build-workflow"])
    check(rc == 0 and "INDEX_STARTED build=build-workflow" in out,
          f"A index-start failed: rc={rc} out={out} err={err}")
    m, _, _ = status(db)
    check(m is not None and m.group("phase") == "building" and
          m.group("build") == "build-workflow",
          "A status should show original building id")

    rc, out, err = run([CLI, db, "index-build", "build-workflow"])
    check(rc == 0 and "INDEX_READY build=build-workflow" in out,
          f"A resume build failed: rc={rc} out={out} err={err}")
    m, _, _ = status(db)
    check(m is not None and m.group("phase") == "ready" and
          m.group("build") == "build-workflow", "A status should be ready")

    expect_lookup(db, "shared-value", "k1")
    expect_lookup(db, "changed-value", "k2")
    expect_lookup(db, "unique-three", "k3")

    # 生效后冲突写入必须失败且无副作用。
    rc, out, err = run([CLI, db, "put", "k3", "changed-value"])
    check(rc == 1 and "unique reverse index conflict" in err,
          f"A post-ready conflict should fail: rc={rc} out={out} err={err}")
    rc, out, err = run([CLI, db, "get", "k3"])
    check(rc == 0 and out.strip() == "unique-three",
          f"A rejected put changed k3: {out!r} {err!r}")
    expect_lookup(db, "changed-value", "k2")

    # 批次交换两个键的值：整批成功且反查切换。
    run([CLI, db, "put", "swap-a", "alpha"])
    run([CLI, db, "put", "swap-b", "beta"])
    spec = root / "swap.tsv"
    spec.write_text("PUT\tswap-a\tbeta\nPUT\tswap-b\talpha\n", encoding="utf-8")
    rc, out, err = run([CLI, db, "import", "SWAP-E2E", spec])
    check(rc == 0 and "IMPORT_OK" in out, f"A swap import failed: {out} {err}")
    expect_lookup(db, "beta", "swap-a")
    expect_lookup(db, "alpha", "swap-b")

    # 批次内部重复：整笔拒绝，批次记录不存在。
    dup_spec = root / "dup.tsv"
    dup_spec.write_text("PUT\tdup-p1\tsame-final\nPUT\tdup-p2\tsame-final\n",
                        encoding="utf-8")
    rc, out, err = run([CLI, db, "import", "DUP-E2E", dup_spec])
    check(rc == 1 and "unique reverse index conflict" in err,
          f"A duplicate batch should fail: rc={rc} out={out} err={err}")
    rc, out, err = run([CLI, db, "info", "DUP-E2E"])
    check(rc == 1, "A rejected batch must not have a batch record")
    rc, out, err = run([CLI, db, "exists", "dup-p1"])
    check(rc == 0 and out.strip() == "0", "A rejected batch left dup-p1")


def case_commit_answer_loss(root):
    print("[B] crash after index activation / indexed Put commit (answer lost)")
    db = root / "commit_crash_db"
    spec = root / "commit_setup.tsv"
    pairs = [(f"k{i:04d}", f"v{i:04d}") for i in range(300)]
    write_spec(spec, pairs)
    rc, out, err = run([CLI, db, "import", "COMMIT-SETUP", spec])
    check(rc == 0 and "IMPORT_OK" in out, f"B setup import failed: {err}")

    rc, out, err = run([CLI, db, "index-start", "commit-build"])
    check(rc == 0, f"B start failed: {err}")

    env = os.environ.copy()
    env["DIRREG_CRASH_AFTER_INDEX_COMMIT"] = "1"
    rc, out, err = run([CLI, db, "index-build", "commit-build"], env=env)
    check(rc == 137, f"B index commit crash expected 137, got {rc}; err={err[-300:]}")
    check("crash-inject" in err and "committed" in err,
          f"B crash marker missing: {err[-300:]}")

    m, _, _ = status(db)
    check(m is not None and m.group("phase") == "ready" and
          m.group("build") == "commit-build",
          "B index must be ready after committed activation despite lost answer")
    expect_lookup(db, "v0123", "k0123")
    expect_lookup(db, "v0000", "k0000")
    expect_lookup(db, "v0299", "k0299")

    # 重送同一建立作业：幂等成功。
    rc, out, err = run([CLI, db, "index-build", "commit-build"])
    check(rc == 0 and "INDEX_READY" in out, f"B resume ready build failed: {err}")

    # 索引生效后的普通 Put 已提交但应答丢失：重开后正/反查一致。
    env2 = os.environ.copy()
    env2["DIRREG_CRASH_AFTER_PUT_COMMIT"] = "1"
    rc, out, err = run([CLI, db, "put", "crash-put-key", "crash-put-value"],
                       env=env2)
    check(rc == 137, f"B put commit crash expected 137, got {rc}; err={err[-300:]}")
    check("Put key 'crash-put-key' committed" in err,
          f"B put crash marker missing: {err[-300:]}")
    expect_lookup(db, "crash-put-value", "crash-put-key")
    rc, out, err = run([CLI, db, "get", "crash-put-key"])
    check(rc == 0 and out.strip() == "crash-put-value",
          f"B crashed put forward read mismatch: {out!r} {err!r}")


def case_sigkill_during_build(root):
    print("[C] SIGKILL during slow build, resume with original id")
    db = root / "kill_build_db"
    n = 1000
    spec = root / "kill_setup.tsv"
    pairs = [(f"kill-k{i:04d}", f"kill-v{i:04d}") for i in range(n)]
    write_spec(spec, pairs)
    rc, out, err = run([CLI, db, "import", "KILL-SETUP", spec])
    check(rc == 0, f"C setup failed: {err}")
    rc, out, err = run([CLI, db, "index-start", "kill-build-id"])
    check(rc == 0, f"C start failed: {err}")

    proc = subprocess.Popen(
        [str(CLI), str(db), "index-build", "kill-build-id",
         "--batch-keys", "1", "--delay-us", "5000"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    time.sleep(0.8)
    killed = False
    if proc.poll() is None:
        proc.kill()
        proc.wait()
        killed = True
    else:
        proc.wait()
    check(killed, "C slow build should still be running after 0.8s")

    m, _, _ = status(db)
    check(m is not None and m.group("phase") == "building" and
          m.group("build") == "kill-build-id",
          "C killed build must remain building under original id")

    rc, out, err = run([CLI, db, "index-build", "kill-build-id"], timeout=180)
    check(rc == 0 and "INDEX_READY build=kill-build-id" in out,
          f"C resume after SIGKILL failed: rc={rc} out={out} err={err}")
    m, _, _ = status(db)
    check(m is not None and m.group("phase") == "ready" and
          int(m.group("keys")) == n,
          f"C resumed index key count bad: {m.groupdict() if m else None}")

    for i in (0, 1, 7, 123, 500, 999):
        expect_lookup(db, f"kill-v{i:04d}", f"kill-k{i:04d}")


def case_wal_tail(root):
    print("[D] WAL tail garbage/partial record with ready index")
    db = root / "wal_index_db"
    n = 60
    spec = root / "wal_setup.tsv"
    pairs = [(f"wal-k{i:03d}", f"wal-v{i:05d}") for i in range(n)]
    write_spec(spec, pairs)
    rc, out, err = run([CLI, db, "import", "WAL-INDEX-SETUP", spec])
    check(rc == 0, f"D setup import failed: {err}")
    rc, out, err = run([CLI, db, "index-enable"])
    check(rc == 0 and "INDEX_ENABLED" in out, f"D enable failed: {out} {err}")

    rc, out, err = run([CLI, db, "put", "wal-a", "value-a"])
    check(rc == 0, f"D put wal-a failed: {err}")
    rc, out, err = run([CLI, db, "put", "wal-b", "value-b"])
    check(rc == 0, f"D put wal-b failed: {err}")

    logs = list(db.glob("*.log"))
    check(bool(logs), f"D no WAL files in {db}")
    if logs:
        log = max(logs, key=lambda p: p.name)
        with open(log, "ab") as f:
            f.write(b"\xff\xfe\x00\x01garbage-unique-index-wal-tail")
            # 伪造长度 0x0fff、实际只有 15 字节载荷的残缺物理记录头。
            f.write(bytes([0, 0, 0, 0, 0xFF, 0x0F, 0x01]))
            f.write(b"partial-index-payload")
            f.flush()
            os.fsync(f.fileno())

    m, _, _ = status(db)
    check(m is not None and m.group("phase") == "ready",
          "D index should remain ready after WAL tail corruption")
    expect_lookup(db, "wal-v00000", "wal-k000")
    expect_lookup(db, "wal-v00059", "wal-k059")
    expect_lookup(db, "value-a", "wal-a")
    expect_lookup(db, "value-b", "wal-b")

    rc, out, err = run([CLI, db, "put", "post-wal", "post-wal-value"])
    check(rc == 0, f"D write after WAL recovery failed: {err}")
    expect_lookup(db, "post-wal-value", "post-wal")


def main():
    ensure_cli()
    root = Path(tempfile.mkdtemp(prefix="dirreg_unique_recovery_"))
    print(f"workdir: {root}")
    try:
        case_workflow(root)
        case_commit_answer_loss(root)
        case_sigkill_during_build(root)
        case_wal_tail(root)
    finally:
        print(f"unique-index recovery artifacts retained under {root}")

    print(f"\n==== unique_index_recovery: {CHECKS} checks, {len(FAILURES)} failures ====")
    if FAILURES:
        for msg in FAILURES:
            print(f"  - {msg}")
        print("RESULT: FAIL")
        return 1
    print("RESULT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
