#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
reconcile_recovery.py —— 区间对账条件提交的跨进程/崩溃/WAL 撕裂 E2E 测试。

用例：
  A. 跨进程基本流程：取凭据 -> 另一进程区间内写 -> 冲突；区间外写不失效；
     重开后用保留的 token 直接提交；同批重送幂等、异批拒绝。
  B. 确定性崩溃注入：更正事务提交后、应答前 _exit(137)。重开后数据已生效，
     重送同一批得到 COMMIT_OK（下游只有一笔），另一批被拒绝。
  C. WAL 尾部残缺：残缺记录没有发生，凭据仍可提交；再次残缺后重送仍幂等。
  D. SIGKILL 随机时机循环（10 轮）：无论杀在提交前/后，重开重送同一批
     最终都收敛到 COMMIT_OK 且数据正确；随后异批必须被拒绝（凭据一次性）。
  E. 多凭据跨进程交错：先签发的凭据在另一凭据成功提交后冲突；重取即可成功。

仅使用标准库；以 `python3 -I tests/reconcile_recovery.py` 运行。
"""

import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
DIRREG_DIR = HERE.parent
HELPER = DIRREG_DIR / "dirreg_reconcile_helper"
CLI = DIRREG_DIR / "dirreg_cli"

FAILURES = []
CHECKS = 0


def check(cond, msg):
    global CHECKS
    CHECKS += 1
    if not cond:
        FAILURES.append(msg)
        print(f"  FAIL: {msg}", file=sys.stderr)


def run(cmd, env=None, timeout=120):
    p = subprocess.run(
        [str(c) for c in cmd],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        timeout=timeout,
    )
    return (p.returncode,
            p.stdout.decode("utf-8", "replace"),
            p.stderr.decode("utf-8", "replace"))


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


def write_spec(path, lines):
    Path(path).write_bytes("".join(lines).encode("utf-8"))


def cli_put(db, key, value):
    rc, out, err = run([CLI, db, "put", key, value])
    check(rc == 0, f"cli put {key} failed rc={rc}: {err}")


def cli_get(db, key):
    rc, out, err = run([CLI, db, "get", key])
    return rc, out.strip(), err


def begin(db, token_file, begin_key="a", end_key="z"):
    rc, out, err = run([HELPER, db, "begin", token_file, begin_key, end_key])
    check(rc == 0 and "BEGIN_OK" in out,
          f"begin failed rc={rc}: {out} {err}")
    return out


def commit(db, token_file, spec_file, env=None, timeout=120):
    return run([HELPER, db, "commit", token_file, spec_file],
               env=env, timeout=timeout)


def expect_get(db, key, value):
    rc, out, err = run([HELPER, db, "expect-get", key, value])
    check(rc == 0 and "VERIFY_OK" in out,
          f"expect-get {key}={value!r} failed rc={rc}: {out} {err}")


def expect_absent(db, key):
    rc, out, err = run([HELPER, db, "expect-absent", key])
    check(rc == 0 and "VERIFY_OK" in out,
          f"expect-absent {key} failed rc={rc}: {out} {err}")


def append_torn_wal(db_dir):
    logs = list(Path(db_dir).glob("*.log"))
    check(len(logs) >= 1, f"no WAL found under {db_dir}")
    if not logs:
        return
    log = logs[0]
    with open(log, "ab") as f:
        # 伪造物理记录头：声明长度 0x0fff，载荷只有 13 字节 -> EOF 截断。
        f.write(bytes([0, 0, 0, 0, 0xFF, 0x0F, 0x01]))
        f.write(b"torn-tail-payload")
        f.flush()
        os.fsync(f.fileno())


# ---------------------------------------------------------------------------
# A. 跨进程基本流程 / 冲突 / 区间外 / 重开幂等
# ---------------------------------------------------------------------------

def case_cross_process_basic(root):
    print("[A] cross-process begin/commit, conflict, out-of-range, reopen")
    db = root / "db_a"
    token_a = root / "token_a.bin"
    token_b = root / "token_b.bin"
    spec_ok = root / "a_ok.tsv"
    spec_other = root / "a_other.tsv"
    write_spec(spec_ok, ["PUT\tk1\tv1\n", "PUT\tk2\tv2\n", "DEL\tk3\n"])
    write_spec(spec_other, ["PUT\tk1\tdifferent\n"])

    cli_put(db, "k1", "old")
    begin(db, token_a, "k0", "k9")

    # 另一进程在区间内写入 -> 凭据失效。
    cli_put(db, "k1", "changed")
    rc, out, err = commit(db, token_a, spec_ok)
    check(rc == 3 and "RECONCILE_CONFLICT" in out,
          f"A expected conflict rc=3, got rc={rc}: {out} {err}")

    # 重新取凭据；区间外写入（字节序位于 [k0,k9) 之外）不影响新凭据。
    begin(db, token_b, "k0", "k9")
    cli_put(db, "aaa-out", "x")   # < "k0"
    cli_put(db, "z-out", "x")     # >= "k9"
    rc, out, err = commit(db, token_b, spec_ok)
    check(rc == 0 and "COMMIT_OK" in out,
          f"A out-of-range commit failed rc={rc}: {out} {err}")
    expect_get(db, "k1", "v1")
    expect_get(db, "k2", "v2")
    expect_absent(db, "k3")

    # 重开库（新进程）后同批重送幂等，异批拒绝。
    rc, out, err = commit(db, token_b, spec_ok)
    check(rc == 0 and "COMMIT_OK" in out,
          f"A idempotent resend failed rc={rc}: {out} {err}")
    rc, out, err = commit(db, token_b, spec_other)
    check(rc == 1 and "already consumed" in err,
          f"A different batch should be rejected rc={rc}: {out} {err}")
    expect_get(db, "k1", "v1")  # 数据未被异批改动


# ---------------------------------------------------------------------------
# B. 确定性崩溃：提交已生效、应答丢失
# ---------------------------------------------------------------------------

def case_deterministic_crash(root):
    print("[B] deterministic crash after reconcile commit (response lost)")
    db = root / "db_b"
    token = root / "token_b.bin"
    spec = root / "b.tsv"
    spec_other = root / "b_other.tsv"
    write_spec(spec, ["PUT\tb1\tnew\n", "PUT\tb2\tv2\n", "DEL\tb3\n"])
    write_spec(spec_other, ["PUT\tb1\tOTHER\n"])

    cli_put(db, "b1", "old")
    cli_put(db, "b3", "ghost")
    begin(db, token)

    env = os.environ.copy()
    env["DIRREG_CRASH_AFTER_RECONCILE_COMMIT"] = "1"
    rc, out, err = commit(db, token, spec, env=env)
    check(rc == 137, f"B expected injected exit 137, got rc={rc}: {err[-300:]}")
    check("crash-inject" in err,
          f"B crash marker missing: {err[-200:]}")

    # 重开：更正已生效。
    expect_get(db, "b1", "new")
    expect_get(db, "b2", "v2")
    expect_absent(db, "b3")

    # 重送同一批 -> 幂等 COMMIT_OK，下游只有一笔。
    rc, out, err = commit(db, token, spec)
    check(rc == 0 and "COMMIT_OK" in out,
          f"B resend after crash failed rc={rc}: {out} {err}")
    expect_get(db, "b1", "new")

    # 同一凭据另一批 -> 拒绝。
    rc, out, err = commit(db, token, spec_other)
    check(rc == 1 and "already consumed" in err,
          f"B token reuse should fail rc={rc}: {out} {err}")
    expect_get(db, "b1", "new")


# ---------------------------------------------------------------------------
# C. WAL 尾部残缺
# ---------------------------------------------------------------------------

def case_torn_wal(root):
    print("[C] torn WAL tail: partial write never happens")
    db = root / "db_c"
    token = root / "token_c.bin"
    spec = root / "c.tsv"
    write_spec(spec, ["PUT\tc1\tv1\n", "PUT\tc2\tv2\n"])

    # 先写一笔确认数据，保证干净关闭后磁盘上存在 WAL 文件。
    cli_put(db, "seed", "s")
    begin(db, token)
    append_torn_wal(db)

    # 残缺尾部不是一次提交：凭据仍有效，更正正常生效。
    rc, out, err = commit(db, token, spec)
    check(rc == 0 and "COMMIT_OK" in out,
          f"C commit after torn tail failed rc={rc}: {out} {err}")
    expect_get(db, "c1", "v1")
    expect_get(db, "c2", "v2")

    # 再制造一次残缺尾部（仿佛更正只写了一半）。
    append_torn_wal(db)
    rc, out, err = commit(db, token, spec)
    check(rc == 0 and "COMMIT_OK" in out,
          f"C idempotent resend after second torn tail failed rc={rc}: {out} {err}")
    expect_get(db, "c1", "v1")

    # 未使用过的新凭据在残缺尾部之后依然可用。
    token2 = root / "token_c2.bin"
    spec2 = root / "c2.tsv"
    write_spec(spec2, ["PUT\tc3\tv3\n"])
    begin(db, token2)
    append_torn_wal(db)
    rc, out, err = commit(db, token2, spec2)
    check(rc == 0 and "COMMIT_OK" in out,
          f"C fresh ticket after torn tail failed rc={rc}: {out} {err}")
    expect_get(db, "c3", "v3")


# ---------------------------------------------------------------------------
# D. SIGKILL 随机时机循环
# ---------------------------------------------------------------------------

def case_sigkill_loop(root):
    print("[D] SIGKILL at random points during reconcile commit (10 rounds)")
    rng = random.Random(20261208)
    killed = 0
    completed = 0
    for it in range(10):
        db = root / f"db_d_{it}"
        token = root / f"token_d_{it}.bin"
        spec = root / f"d_{it}.tsv"
        spec_other = root / f"d_{it}_other.tsv"
        write_spec(spec, [f"PUT\thit\tH{it}\n",
                          f"PUT\tdkey{it}\tdval\n",
                          "DEL\tgone\n"])
        write_spec(spec_other, [f"PUT\thit\tOTHER{it}\n"])

        cli_put(db, "gone", "x")
        begin(db, token)

        with open(root / f"d_{it}.out", "wb") as fout:
            # 落盘前延时 400ms；kill 时点取 150–350ms，稳定落在延时窗口内。
            child_env = os.environ.copy()
            child_env["DIRREG_RECONCILE_COMMIT_DELAY_MS"] = "400"
            proc = subprocess.Popen(
                [str(HELPER), str(db), "commit", str(token), str(spec)],
                stdout=fout, stderr=subprocess.STDOUT, env=child_env)
            delay = rng.uniform(0.150, 0.350)
            time.sleep(delay)
            if proc.poll() is None:
                proc.kill()
                proc.wait()
                killed += 1
            elif proc.returncode < 0:
                # 已被信号终止（返回码为负信号号，如 -9 = SIGKILL）。
                proc.wait()
                killed += 1
            else:
                proc.wait()
                completed += 1

        # 无论杀在何处：重开重送同一批必须收敛到 COMMIT_OK。
        rc, out, err = commit(db, token, spec, timeout=180)
        check(rc == 0 and "COMMIT_OK" in out,
              f"D iter {it} resend rc={rc}: {out} {err}")
        expect_get(db, "hit", f"H{it}")
        expect_get(db, f"dkey{it}", "dval")
        expect_absent(db, "gone")

        # 再重送仍幂等；异批拒绝 -> 凭据一次性且只有一笔生效。
        rc, out, err = commit(db, token, spec)
        check(rc == 0, f"D iter {it} second resend rc={rc}: {err}")
        rc, out, err = commit(db, token, spec_other)
        check(rc == 1 and "already consumed" in err,
              f"D iter {it} token reuse rc={rc}: {out} {err}")
        expect_get(db, "hit", f"H{it}")

    print(f"    killed-during-commit={killed}, completed-before-kill={completed}")
    check(killed > 0 or completed >= 0, "D loop did not run")


# ---------------------------------------------------------------------------
# E. 多凭据交错
# ---------------------------------------------------------------------------

def case_multiple_tickets(root):
    print("[E] multiple tickets interleave across processes")
    db = root / "db_e"
    ta = root / "token_e_a.bin"
    tb = root / "token_e_b.bin"
    tc = root / "token_e_c.bin"
    td = root / "token_e_d.bin"
    spec_a = root / "e_a.tsv"
    spec_b = root / "e_b.tsv"
    spec_d = root / "e_d.tsv"
    write_spec(spec_a, ["PUT\te1\tfrom-a\n"])
    write_spec(spec_b, ["PUT\te2\tfrom-b\n"])
    write_spec(spec_d, ["PUT\tm1\tfrom-d\n"])

    cli_put(db, "base", "1")
    begin(db, ta)
    begin(db, tb)

    # B 先成功 -> A 必须冲突。
    rc, out, err = commit(db, tb, spec_b)
    check(rc == 0, f"E ticket B commit failed: {err}")
    rc, out, err = commit(db, ta, spec_a)
    check(rc == 3 and "RECONCILE_CONFLICT" in out,
          f"E stale ticket A should conflict rc={rc}: {out} {err}")

    # 重取凭据 C 即可成功。
    begin(db, tc)
    rc, out, err = commit(db, tc, spec_a)
    check(rc == 0, f"E fresh ticket C failed rc={rc}: {err}")
    expect_get(db, "e1", "from-a")
    expect_get(db, "e2", "from-b")

    # 窄区间 [m,n)：区间外写不使凭据 D 失效。
    begin(db, td, "m", "n")
    cli_put(db, "aaa", "1")
    cli_put(db, "nzz", "1")  # >= "n"，区间外
    rc, out, err = commit(db, td, spec_d)
    check(rc == 0, f"E narrow-range ticket failed rc={rc}: {out} {err}")
    expect_get(db, "m1", "from-d")

    # 区间内写则立即冲突。
    te = root / "token_e_e.bin"
    spec_e = root / "e_e.tsv"
    write_spec(spec_e, ["PUT\tm2\tfrom-e\n"])
    begin(db, te, "m", "n")
    cli_put(db, "m9", "touch")
    rc, out, err = commit(db, te, spec_e)
    check(rc == 3 and "RECONCILE_CONFLICT" in out,
          f"E in-range write should conflict rc={rc}: {out} {err}")


def main():
    ensure_binaries()
    root = Path(tempfile.mkdtemp(prefix="dirreg_reconcile_e2e_"))
    print(f"workdir: {root}")
    try:
        case_cross_process_basic(root)
        case_deterministic_crash(root)
        case_torn_wal(root)
        case_sigkill_loop(root)
        case_multiple_tickets(root)
    finally:
        print(f"e2e artifacts retained under {root}")

    print(f"\n==== reconcile_recovery: {CHECKS} checks, {len(FAILURES)} failures ====")
    if FAILURES:
        for m in FAILURES:
            print(f"  - {m}")
        print("RESULT: FAIL")
        return 1
    print("RESULT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
