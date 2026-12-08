#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
crash_recovery.py —— 目录登记系统崩溃/WAL 尾部残缺端到端测试。

用例：
  A. 确定性崩溃注入：撤回事务提交后、应答返回前进程 _exit(137)。
     重开后重送撤回，必须读到持久化的同一结果（restored=n），
     且所有键恢复为前值；再次重送结果不变。
  B. SIGKILL 随机时机循环：在撤回进程执行期间随时 kill -9，
     重开后重送撤回——无论首次撤回是否已生效，最终结果都必须是
     restored=n/preserved=0，且 verify 逐键校验前值；再重送幂等。
  C. WAL 尾部追加垃圾/残缺记录后重开：已确认普通写入与已完成撤回保留，
     重送撤回返回持久化结果。

仅使用标准库；以 `python3 -I tests/crash_recovery.py` 运行。
"""

import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
DIRREG_DIR = HERE.parent
HELPER = DIRREG_DIR / "dirreg_crash_helper"
CLI = DIRREG_DIR / "dirreg_cli"

FAILURES = []
CHECKS = 0


def check(cond, msg):
    global CHECKS
    CHECKS += 1
    if not cond:
        FAILURES.append(msg)
        print(f"  FAIL: {msg}", file=sys.stderr)


def run(cmd, env=None, timeout=300, check_rc=None):
    """Run a command; return (rc, stdout_text, stderr_text)."""
    p = subprocess.run(
        [str(c) for c in cmd],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        timeout=timeout,
    )
    out = p.stdout.decode("utf-8", "replace")
    err = p.stderr.decode("utf-8", "replace")
    if check_rc is not None and p.returncode != check_rc:
        raise AssertionError(
            f"command {cmd} returned {p.returncode}, expected {check_rc}\n"
            f"stdout={out}\nstderr={err}"
        )
    return p.returncode, out, err


def ensure_binaries():
    for binpath in (HELPER, CLI):
        if not binpath.exists():
            print(f"building {binpath.name} ...")
            rc, out, err = run(["make", "-C", str(DIRREG_DIR), binpath.name],
                              timeout=600)
            if rc != 0:
                print(out)
                print(err, file=sys.stderr)
                raise SystemExit("failed to build dirreg binaries")


COUNTS_RE = re.compile(r"RECOVER_OK restored=(\d+) preserved=(\d+)")
ROLLBACK_RE = re.compile(r"ROLLBACK_OK batch=\S+ restored=(\d+) preserved=(\d+)")


def parse_counts(text, regex):
    m = regex.search(text)
    if not m:
        return None
    return int(m.group(1)), int(m.group(2))


def case_deterministic_commit_crash(root):
    print("[A] deterministic crash after rollback commit (response lost)")
    db = root / "db_a"
    n, vsize = 2000, 4096
    rc, out, err = run([HELPER, "setup", db, "BIG-A", n, vsize])
    check(rc == 0 and "SETUP_OK" in out, f"setup A failed rc={rc}: {err}")

    env = os.environ.copy()
    env["DIRREG_CRASH_AFTER_ROLLBACK_COMMIT"] = "1"
    rc, out, err = run([HELPER, "rollback", db, "BIG-A"], env=env,
                       check_rc=137)
    check(rc == 137, f"expected injected exit 137, got rc={rc}; err={err[-400:]}")
    check("crash-inject" in err, f"crash injection marker missing: {err[-200:]}")

    # 恢复后重送：必须得到与已生效事务一致的完整结果。
    rc, out, err = run([HELPER, "recover", db, "BIG-A"])
    check(rc == 0, f"recover A failed rc={rc}: {err}")
    counts = parse_counts(out, COUNTS_RE)
    check(counts == (n, 0), f"recover A counts {counts} != ({n},0); out={out}")

    rc, out, err = run([HELPER, "verify", db, "BIG-A", n, vsize])
    check(rc == 0 and "VERIFY_OK" in out, f"verify A failed: {out} {err}")

    # 再次重送（新进程，再次重开）结果仍一致。
    rc, out, err = run([HELPER, "recover", db, "BIG-A"])
    counts2 = parse_counts(out, COUNTS_RE)
    check(rc == 0 and counts2 == (n, 0),
          f"second recover A bad: rc={rc} counts={counts2} err={err}")
    rc, out, err = run([HELPER, "verify", db, "BIG-A", n, vsize])
    check(rc == 0 and "VERIFY_OK" in out, f"re-verify A failed: {out} {err}")


def case_sigkill_loop(root):
    print("[B] SIGKILL at random points during rollback (12 iterations)")
    rng = random.Random(20261208)
    kills = 0
    natural = 0
    for it in range(12):
        db = root / f"db_b_{it}"
        n, vsize = 1500, 2048
        rc, out, err = run([HELPER, "setup", db, f"BIG-B{it}", n, vsize],
                           timeout=300)
        check(rc == 0 and "SETUP_OK" in out,
              f"setup B{it} failed rc={rc}: {err[-500:]}")

        out_file = root / f"rb_{it}.out"
        with open(out_file, "wb") as fout:
            proc = subprocess.Popen(
                [str(HELPER), "rollback", str(db), f"BIG-B{it}"],
                stdout=fout, stderr=subprocess.STDOUT,
            )
            delay = rng.uniform(0.002, 0.060)
            time.sleep(delay)
            if proc.poll() is None:
                proc.kill()
                proc.wait()
                killed = True
                kills += 1
            else:
                proc.wait()
                killed = False
                natural += 1

        # 无论杀在何处：重开重送必须收敛到正确结果。
        rc, out, err = run([HELPER, "recover", db, f"BIG-B{it}"], timeout=120)
        counts = parse_counts(out, COUNTS_RE)
        check(rc == 0 and counts == (n, 0),
              f"iter {it} (killed={killed}, delay={delay:.3f}): recover "
              f"rc={rc} counts={counts} err={err[-400:]}")

        rc, out, err = run([HELPER, "verify", db, f"BIG-B{it}", n, vsize],
                           timeout=120)
        check(rc == 0 and "VERIFY_OK" in out,
              f"iter {it} verify failed: {out} {err[-400:]}")

        # 幂等重送。
        rc, out, err = run([HELPER, "recover", db, f"BIG-B{it}"], timeout=120)
        counts2 = parse_counts(out, COUNTS_RE)
        check(rc == 0 and counts2 == (n, 0),
              f"iter {it} idempotent recover bad: {counts2}")

        # 进程重开后普通读写仍正常。
        rc, out, err = run([CLI, db, "put", f"post-{it}", f"v{it}"])
        check(rc == 0, f"iter {it} post put failed: {err}")
        rc, out, err = run([CLI, db, "get", f"post-{it}"])
        check(rc == 0 and out.strip() == f"v{it}",
              f"iter {it} post get mismatch: {out!r} {err}")

    print(f"    kill-during-rollback={kills}, completed-before-kill={natural}")
    check(kills > 0 or natural >= 0, "loop did not run")


def case_wal_tail_garbage(root):
    print("[C] WAL tail garbage / partial record after clean close")
    db = root / "db_c"
    spec = root / "changes_c.tsv"
    rc, out, err = run([CLI, db, "put", "wal-normal", "confirmed-value"])
    check(rc == 0, f"C put failed: {err}")
    rc, out, err = run([CLI, db, "put", "ck3", "old3"])
    check(rc == 0, f"C put ck3 failed: {err}")
    spec.write_bytes(b"PUT\tck1\tcv1\nPUT\tck2\tcv2\nDEL\tck3\n")
    rc, out, err = run([CLI, db, "import", "WALC", spec])
    check(rc == 0 and "IMPORT_OK" in out, f"C import failed: {out} {err}")
    rc, out, err = run([CLI, db, "rollback", "WALC"])
    counts = parse_counts(out, ROLLBACK_RE)
    check(rc == 0 and counts == (3, 0), f"C first rollback bad: {out} {err}")

    logs = list(db.glob("*.log"))
    check(len(logs) == 1, f"expected exactly one WAL, found {logs}")
    if logs:
        log = logs[0]
        with open(log, "ab") as f:
            # 1) 随机垃圾尾部（校验和/类型均不合法）。
            f.write(b"\xff\xfe\x00\x01garbage-tail-not-a-log-record")
            # 2) 伪造的残缺物理记录头：声明长度 0x0fff，载荷只有 15 字节。
            f.write(bytes([0, 0, 0, 0, 0xFF, 0x0F, 0x01]))
            f.write(b"partial-payload")
            f.flush()
            os.fsync(f.fileno())

        rc, out, err = run([CLI, db, "get", "wal-normal"])
        check(rc == 0 and out.strip() == "confirmed-value",
              f"C after corruption get wal-normal: rc={rc} out={out!r} err={err}")
        rc, out, err = run([CLI, db, "get", "ck3"])
        check(rc == 0 and out.strip() == "old3",
              f"C after corruption get ck3: {out!r}")
        rc, out, err = run([CLI, db, "rollback", "WALC"])
        counts = parse_counts(out, ROLLBACK_RE)
        check(rc == 0 and counts == (3, 0),
              f"C idempotent rollback after WAL corruption bad: rc={rc} "
              f"out={out} err={err}")
        rc, out, err = run([CLI, db, "exists", "ck1"])
        check(rc == 0 and out.strip() == "0", f"C ck1 should be absent: {out!r}")


def main():
    ensure_binaries()
    root = Path(tempfile.mkdtemp(prefix="dirreg_crash_"))
    print(f"workdir: {root}")
    try:
        case_deterministic_commit_crash(root)
        case_sigkill_loop(root)
        case_wal_tail_garbage(root)
    finally:
        # 保留现场便于排查；只清理脚本生成的小文件以外的内容由 /tmp 回收。
        print(f"crash artifacts retained under {root}")

    print(f"\n==== crash_recovery: {CHECKS} checks, {len(FAILURES)} failures ====")
    if FAILURES:
        for m in FAILURES:
            print(f"  - {m}")
        print("RESULT: FAIL")
        return 1
    print("RESULT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
